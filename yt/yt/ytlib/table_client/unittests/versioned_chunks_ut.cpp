#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/ytlib/chunk_client/chunk_fragment_reader.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_options.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_statistics.h>
#include <yt/yt/ytlib/chunk_client/chunk_spec.h>
#include <yt/yt/ytlib/chunk_client/client_block_cache.h>
#include <yt/yt/ytlib/chunk_client/memory_reader.h>
#include <yt/yt/ytlib/chunk_client/memory_writer.h>
#include <yt/yt/ytlib/chunk_client/preloaded_block_cache.h>

#include <yt/yt/ytlib/columnar_chunk_format/versioned_chunk_reader.h>

#include <yt/yt/ytlib/table_chunk_format/string_column_writer.h>

#include <yt/yt/ytlib/table_client/cache_based_versioned_chunk_reader.h>
#include <yt/yt/ytlib/table_client/cached_versioned_chunk_meta.h>
#include <yt/yt/ytlib/table_client/chunk_column_mapping.h>
#include <yt/yt/ytlib/table_client/chunk_index_read_controller.h>
#include <yt/yt/ytlib/table_client/chunk_lookup_hash_table.h>
#include <yt/yt/ytlib/table_client/chunk_state.h>
#include <yt/yt/ytlib/table_client/config.h>
#include <yt/yt/ytlib/table_client/indexed_versioned_chunk_reader.h>
#include <yt/yt/ytlib/table_client/versioned_chunk_reader.h>
#include <yt/yt/ytlib/table_client/versioned_chunk_writer.h>

#include <yt/yt/ytlib/transaction_client/public.h>

#include <yt/yt/client/table_client/comparator.h>
#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/versioned_reader.h>
#include <yt/yt/client/table_client/versioned_row.h>
#include <yt/yt/client/table_client/versioned_writer.h>

#include <yt/yt/client/table_client/unittests/helpers/helpers.h>

#include <yt/yt/client/transaction_client/ts_literal.h>

#include <yt/yt/core/compression/public.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/random.h>
#include <yt/yt/core/misc/ref_counted_tracker.h>

#include <yt/yt/library/numeric/algorithm_helpers.h>

#include <yt/yt/library/query/engine_api/column_evaluator.h>
#include <yt/yt/library/query/engine_api/config.h>

#include <library/cpp/yt/misc/range_formatters.h>

#include <util/random/shuffle.h>

namespace NYT::NTableClient {
namespace {

using namespace NChunkClient;
using namespace NChunkClient::NProto;
using namespace NConcurrency;
using namespace NTransactionClient;

using NYT::FromProto;
using NTransactionClient::operator""_ts;

////////////////////////////////////////////////////////////////////////////////

const std::string A("a");
const std::optional<TStringBuf> AOpt = A;
const std::string B("b");

////////////////////////////////////////////////////////////////////////////////

struct TTestOptions
{
    EOptimizeFor OptimizeFor = EOptimizeFor::Scan;
    std::optional<EChunkFormat> ChunkFormat;
    bool UseNewReader = false;
    bool UseIndexedReaderForLookup = false;
    bool UseBlockCacheForIndexedReader = false;
    // Cache based mode.
    bool CacheBased = false;
    bool SkipValueBlocksForMissingKeys = false;
    bool CompressBlockLastKeys = false;
};

void FormatValue(TStringBuilderBase* builder, const TTestOptions& options, TStringBuf /*spec*/)
{
    Format(
        builder,
        "%v%v%v%v%v%v%v%v",
        options.OptimizeFor,
        options.ChunkFormat ? ToString(*options.ChunkFormat) : "",
        options.UseNewReader ? "New" : "",
        options.UseIndexedReaderForLookup ? "IndexedReader" : "",
        (options.UseBlockCacheForIndexedReader && options.UseIndexedReaderForLookup) ? "WithBlockCache" : "",
        options.CacheBased ? "CacheBased" : "",
        options.SkipValueBlocksForMissingKeys ? "SkipValueBlocksForMissingKeys" : "",
        options.CompressBlockLastKeys ? "CompressBlockLastKeys" : "");
}

const auto TestOptionsValues = testing::Values(
    TTestOptions{.OptimizeFor = EOptimizeFor::Scan},
    TTestOptions{.OptimizeFor = EOptimizeFor::Scan, .UseNewReader = true},
    TTestOptions{.OptimizeFor = EOptimizeFor::Scan, .UseNewReader = true, .CacheBased = true},
    TTestOptions{.OptimizeFor = EOptimizeFor::Scan, .UseNewReader = true, .CompressBlockLastKeys = true},
    TTestOptions{.OptimizeFor = EOptimizeFor::Scan, .UseNewReader = true, .CacheBased = true, .CompressBlockLastKeys = true},
    TTestOptions{.OptimizeFor = EOptimizeFor::Lookup},
    TTestOptions{.OptimizeFor = EOptimizeFor::Lookup, .CacheBased = true},
    TTestOptions{.OptimizeFor = EOptimizeFor::Lookup, .ChunkFormat = EChunkFormat::TableVersionedIndexed},
    TTestOptions{.OptimizeFor = EOptimizeFor::Lookup, .ChunkFormat = EChunkFormat::TableVersionedSlim});

////////////////////////////////////////////////////////////////////////////////

class TMockChunkFragmentReader
    : public IChunkFragmentReader
{
public:
    TMockChunkFragmentReader(IChunkReaderPtr chunkReader)
        : ChunkReader_(std::move(chunkReader))
    { }

    TFuture<TReadFragmentsResponse> ReadFragments(
        std::vector<TChunkFragmentRequest> requests,
        TClientChunkReadOptions options) override
    {
        TReadFragmentsResponse response;
        for (const auto& request : requests) {
            auto block = WaitForFast(ChunkReader_->ReadBlocks(
                IChunkReader::TReadBlocksOptions{
                    .ClientOptions = options,
                },
                {request.BlockIndex}))
                .ValueOrThrow()[0].Data;

            response.Fragments.push_back(block.Slice(
                request.BlockOffset,
                request.BlockOffset + request.Length));
        }

        return MakeFuture(std::move(response));
    }

private:
    const IChunkReaderPtr ChunkReader_;
};

struct TBlockProvider
    : public NColumnarChunkFormat::IBlockDataProvider
{
    TChunkId ChunkId;
    IBlockCachePtr BlockCache;

    TBlockProvider(TChunkId chunkId, IBlockCachePtr blockCache)
        : ChunkId(chunkId)
        , BlockCache(blockCache)
    { }

    const char* GetBlock(ui32 blockIndex) override
    {
        NChunkClient::TBlockId blockId(ChunkId, blockIndex);
        auto cachedBlock = BlockCache->FindBlock(blockId, EBlockType::UncompressedData);

        if (!cachedBlock) {
            THROW_ERROR_EXCEPTION("Using lookup hash table with compressed in memory mode is not supported");
        }

        return cachedBlock.Data.Begin();
    }
};

struct TSentinelCookie
{ };

class TDisposingBlockCache
    : public IBlockCache
{
public:
    explicit TDisposingBlockCache(IBlockCachePtr underlying)
        : Underlying_(std::move(underlying))
    { }

    void PutBlock(
        const NChunkClient::TBlockId& /*id*/,
        EBlockType /*type*/,
        const TBlock& /*data*/) override
    { }

    TCachedBlock FindBlock(
        const NChunkClient::TBlockId& id,
        EBlockType type) override
    {
        auto cachedBlock = Underlying_->FindBlock(id, type);

        UsedBlocks_.push_back(TSharedMutableRef::MakeCopy<TSentinelCookie>(cachedBlock.Data));

        struct TDamagingMemoryHolder
            : public TSharedRangeHolder
        {
            TDamagingMemoryHolder(const TSharedMutableRef& sharedRef)
                : Ref(sharedRef, sharedRef.GetHolder())
            { }

            TSharedMutableRef Ref;

            ~TDamagingMemoryHolder()
            {
                for (char& data : Ref) {
                    data = 0xfe;
                }
            }
        };

        cachedBlock.Data = TSharedRef(UsedBlocks_.back(), New<TDamagingMemoryHolder>(UsedBlocks_.back()));

        return cachedBlock;
    }

    EBlockType GetSupportedBlockTypes() const override
    {
        return EBlockType::UncompressedData;
    }

    bool IsBlockTypeActive(EBlockType blockType) const override
    {
        return blockType == EBlockType::UncompressedData;
    }

    std::unique_ptr<ICachedBlockCookie> GetBlockCookie(
        const NChunkClient::TBlockId& /*id*/,
        EBlockType /*type*/) override
    {
        return nullptr;
    }

    void RemoveChunkBlocks(const TChunkId& /*chunkId*/) override
    { }

    THashSet<NChunkClient::TBlockInfo> GetCachedBlocksByChunkId(TChunkId /*chunkId*/, EBlockType /*type*/) override
    {
        return {};
    }

private:
    const IBlockCachePtr Underlying_;
    std::vector<TSharedMutableRef> UsedBlocks_;
};

IBlockCachePtr CreateDisposingBlockCache(IBlockCachePtr underlying)
{
    return New<TDisposingBlockCache>(underlying);
}

////////////////////////////////////////////////////////////////////////////////

// ToDo(psushin): rewrite this legacy test.
class TVersionedChunkLookupTest
    : public ::testing::Test
    , public testing::WithParamInterface<TTestOptions>
{
protected:
    const TTableSchemaPtr Schema = New<TTableSchema>(std::vector{
        TColumnSchema("k1", EValueType::String)
            .SetSortOrder(ESortOrder::Ascending),
        TColumnSchema("k2", EValueType::Int64)
            .SetSortOrder(ESortOrder::Ascending),
        TColumnSchema("k3", EValueType::Double)
            .SetSortOrder(ESortOrder::Ascending),
        TColumnSchema("v1", EValueType::Int64),
        TColumnSchema("v2", EValueType::Int64)
    });

    IChunkReaderPtr MemoryReader;
    IBlockCachePtr SystemBlockCache;
    TKeyComparer KeyComparer;

    void FillKey(
        TMutableVersionedRow row,
        std::optional<TStringBuf> k1,
        std::optional<i64> k2,
        std::optional<double> k3)
    {
        row.Keys()[0] = k1
            ? MakeUnversionedStringValue(*k1, 0)
            : MakeUnversionedSentinelValue(EValueType::Null, 0);
        row.Keys()[1] = k2
            ? MakeUnversionedInt64Value(*k2, 1)
            : MakeUnversionedSentinelValue(EValueType::Null, 1);
        row.Keys()[2] = k3
            ? MakeUnversionedDoubleValue(*k3, 2)
            : MakeUnversionedSentinelValue(EValueType::Null, 2);
    }

    TVersionedRow CreateSingleRow(TChunkedMemoryPool* memoryPool, int index)
    {
        auto row = TMutableVersionedRow::Allocate(memoryPool, 3, 3, 3, 1);
        FillKey(row, AOpt, std::make_optional(index), std::nullopt);

        // v1
        row.Values()[0] = MakeVersionedInt64Value(8, 11_ts, 3);
        row.Values()[1] = MakeVersionedInt64Value(7, 3_ts, 3);
        // v2
        row.Values()[2] = MakeVersionedSentinelValue(EValueType::Null, 5_ts, 4);

        row.WriteTimestamps()[2] = 3_ts;
        row.WriteTimestamps()[1] = 5_ts;
        row.WriteTimestamps()[0] = 11_ts;

        row.DeleteTimestamps()[0] = 9_ts;
        return row;
    }

    int CreateManyRows(
        TChunkedMemoryPool* memoryPool,
        std::vector<TVersionedRow>* rows,
        int startIndex)
    {
        const int N = 100000;
        for (int i = 0; i < N; ++i) {
            rows->push_back(CreateSingleRow(memoryPool, startIndex + i));
        }
        return startIndex + N;
    }

    void WriteManyRows(const TTestOptions& testOptions)
    {
        auto memoryWriter = New<TMemoryWriter>();

        auto config = New<TChunkWriterConfig>();
        config->BlockSize = testOptions.ChunkFormat == EChunkFormat::TableVersionedIndexed
            ? THashTableChunkIndexFormatDetail::SectorSize + 1
            : 1025;
        config->EnableSegmentMetaInBlocks = true;
        config->EnableColumnMetaInChunkMeta = !testOptions.UseNewReader;
        config->Postprocess();

        auto options = New<TChunkWriterOptions>();
        options->OptimizeFor = testOptions.OptimizeFor;
        options->ChunkFormat = testOptions.ChunkFormat;
        options->Postprocess();

        auto chunkWriter = CreateVersionedChunkWriter(
            config,
            options,
            Schema,
            memoryWriter,
            /*writeBlocksOptions*/ {});

        int startIndex = 0;
        TChunkedMemoryPool memoryPool;
        for (int i = 0; i < 3; ++i) {
            std::vector<TVersionedRow> rows;
            startIndex = CreateManyRows(&memoryPool, &rows, startIndex);

            if (!chunkWriter->Write(rows)) {
                WaitForFast(chunkWriter->GetReadyEvent())
                    .ThrowOnError();
            }

            // NB: Check that chunk writers does not refer to rows after Write.
            memoryPool.Clear();
        }

        EXPECT_TRUE(WaitForFast(chunkWriter->Close()).IsOK());

        // Initialize reader.
        MemoryReader = CreateMemoryReader(
            memoryWriter->GetChunkMeta(),
            memoryWriter->GetBlocks());

        auto systemBlockCacheConfig = New<TBlockCacheConfig>();
        systemBlockCacheConfig->HashTableChunkIndex->Capacity = 10_MB;
        SystemBlockCache = CreateClientBlockCache(
            systemBlockCacheConfig,
            EBlockType::HashTableChunkIndex,
            GetNullMemoryUsageTracker());
        YT_VERIFY(SystemBlockCache->IsBlockTypeActive(EBlockType::HashTableChunkIndex));
    }

    void DoTest(const TTestOptions& testOptions)
    {
        WriteManyRows(testOptions);

        auto chunkMeta = WaitFor(MemoryReader->GetMeta(/*options*/ {})
            .Apply(BIND(
                &(testOptions.CompressBlockLastKeys
                    ? TCachedVersionedChunkMeta::CreateWithCompressedBlockLastKeys
                    : TCachedVersionedChunkMeta::Create),
                /*prepareColumnarMeta*/ false,
                /*memoryTracker*/ nullptr)))
            .ValueOrThrow();

        {
            TChunkedMemoryPool pool;
            TUnversionedOwningRowBuilder builder;

            std::vector<TVersionedRow> expectedRows;
            std::vector<TLegacyOwningKey> owningKeys;

            // Before the first key.

            builder.AddValue(MakeUnversionedStringValue(A, 0));
            builder.AddValue(MakeUnversionedSentinelValue(EValueType::Null, 1));
            builder.AddValue(MakeUnversionedSentinelValue(EValueType::Null, 2));
            owningKeys.push_back(builder.FinishRow());
            expectedRows.push_back(TVersionedRow());

            // The first key.
            builder.AddValue(MakeUnversionedStringValue(A, 0));
            builder.AddValue(MakeUnversionedInt64Value(0, 1));
            builder.AddValue(MakeUnversionedSentinelValue(EValueType::Null, 2));
            owningKeys.push_back(builder.FinishRow());

            auto row = TMutableVersionedRow::Allocate(&pool, 3, 1, 1, 1);
            FillKey(row, AOpt, std::make_optional(0), std::nullopt);
            row.Values()[0] = MakeVersionedInt64Value(8, 11_ts, 3);
            row.WriteTimestamps()[0] = 11_ts;
            row.DeleteTimestamps()[0] = 9_ts;
            expectedRows.push_back(row);

            // Somewhere in the middle.
            builder.AddValue(MakeUnversionedStringValue(A, 0));
            builder.AddValue(MakeUnversionedInt64Value(150000, 1));
            builder.AddValue(MakeUnversionedSentinelValue(EValueType::Null, 2));
            owningKeys.push_back(builder.FinishRow());

            row = TMutableVersionedRow::Allocate(&pool, 3, 1, 1, 1);
            FillKey(row, AOpt, std::make_optional(150000), std::nullopt);
            row.Values()[0] = MakeVersionedInt64Value(8, 11_ts, 3);
            row.WriteTimestamps()[0] = 11_ts;
            row.DeleteTimestamps()[0] = 9_ts;
            expectedRows.push_back(row);

            // After the last key.
            builder.AddValue(MakeUnversionedStringValue(A, 0));
            builder.AddValue(MakeUnversionedInt64Value(350000, 1));
            builder.AddValue(MakeUnversionedSentinelValue(EValueType::Null, 2));
            owningKeys.push_back(builder.FinishRow());
            expectedRows.push_back(TVersionedRow());

            // After the previous key, that was after the last.
            builder.AddValue(MakeUnversionedStringValue(B, 0));
            builder.AddValue(MakeUnversionedSentinelValue(EValueType::Null, 1));
            builder.AddValue(MakeUnversionedSentinelValue(EValueType::Null, 2));
            owningKeys.push_back(builder.FinishRow());
            expectedRows.push_back(TVersionedRow());

            std::vector<TLegacyKey> keys;
            for (const auto& owningKey : owningKeys) {
                keys.push_back(owningKey);
            }

            auto sharedKeys = MakeSharedRange(std::move(keys), std::move(owningKeys));

            auto chunkState = New<TChunkState>(TChunkState{
                .BlockCache = GetNullBlockCache(),
                .KeyComparer = KeyComparer,
                .TableSchema = Schema,
            });

            YT_VERIFY(!testOptions.UseNewReader || !testOptions.UseIndexedReaderForLookup);

            IVersionedReaderPtr versionedReader;
            if (testOptions.UseNewReader) {
                auto createBlockWindowManagerFactory = testOptions.SkipValueBlocksForMissingKeys
                    ? NColumnarChunkFormat::CreateSimpleAsyncBlockWindowManagerFactory
                    : NColumnarChunkFormat::CreateAsyncBlockWindowManagerFactory;

                auto blockManagerFactory = testOptions.CacheBased
                    ? NColumnarChunkFormat::CreateSyncBlockWindowManagerFactory(
                        CreateDisposingBlockCache(GetPreloadedBlockCache(MemoryReader)),
                        chunkMeta,
                        MemoryReader->GetChunkId())
                    : createBlockWindowManagerFactory(
                        TChunkReaderConfig::GetDefault(),
                        MemoryReader,
                        chunkState->BlockCache,
                        /*chunkReadOptions*/ {},
                        chunkMeta,
                        nullptr,
                        std::nullopt);

                versionedReader = NColumnarChunkFormat::CreateVersionedChunkReader(
                    sharedKeys,
                    MaxTimestamp,
                    chunkMeta,
                    Schema,
                    TColumnFilter(),
                    /*chunkColumnMapping*/ nullptr,
                    blockManagerFactory,
                    /*produceAll*/ false,
                    nullptr,
                    nullptr,
                    nullptr,
                    testOptions.SkipValueBlocksForMissingKeys);
            } else if (testOptions.UseIndexedReaderForLookup) {
                auto blockCache = testOptions.UseBlockCacheForIndexedReader
                    ? SystemBlockCache
                    : GetNullBlockCache();
                auto controller = CreateChunkIndexReadController(
                    /*chunkId*/ TGuid::Create(),
                    TColumnFilter(),
                    std::move(chunkMeta),
                    sharedKeys,
                    KeyComparer,
                    Schema,
                    MaxTimestamp,
                    /*produceAllVersions*/ false,
                    blockCache,
                    /*testingOptions*/ std::nullopt);
                auto chunkFragmentReader = New<TMockChunkFragmentReader>(MemoryReader);
                versionedReader = CreateIndexedVersionedChunkReader(
                    /*chunkReadOptions*/ {},
                    std::move(controller),
                    MemoryReader,
                    std::move(chunkFragmentReader));
            } else {
                versionedReader = CreateVersionedChunkReader(
                    CreateColumnEvaluatorCache(New<NQueryClient::TColumnEvaluatorCacheConfig>()),
                    TChunkReaderConfig::GetDefault(),
                    MemoryReader,
                    std::move(chunkState),
                    std::move(chunkMeta),
                    /*chunkReadOptions*/ {},
                    sharedKeys,
                    TColumnFilter(),
                    MaxTimestamp,
                    /*produceAllVersions*/ false);
            }

            EXPECT_TRUE(WaitForFast(versionedReader->Open()).IsOK());
            EXPECT_TRUE(WaitForFast(versionedReader->GetReadyEvent()).IsOK());

            CheckResult(std::move(expectedRows), versionedReader);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_P(TVersionedChunkLookupTest, Lookup)
{
    DoTest(GetParam());
}

const auto LookupTestOptionsValues = testing::Values(
    TTestOptions{.OptimizeFor = EOptimizeFor::Scan},
    TTestOptions{.OptimizeFor = EOptimizeFor::Scan, .UseNewReader = true},
    TTestOptions{.OptimizeFor = EOptimizeFor::Scan, .UseNewReader = true, .CacheBased = true},
    TTestOptions{.OptimizeFor = EOptimizeFor::Scan, .UseNewReader = true, .CompressBlockLastKeys = true},
    TTestOptions{.OptimizeFor = EOptimizeFor::Scan, .UseNewReader = true, .CacheBased = true, .CompressBlockLastKeys = true},
    TTestOptions{.OptimizeFor = EOptimizeFor::Lookup},
    TTestOptions{.OptimizeFor = EOptimizeFor::Lookup, .CacheBased = true},
    TTestOptions{.OptimizeFor = EOptimizeFor::Lookup, .ChunkFormat = EChunkFormat::TableVersionedIndexed},
    TTestOptions{.OptimizeFor = EOptimizeFor::Lookup, .ChunkFormat = EChunkFormat::TableVersionedIndexed, .UseIndexedReaderForLookup = true},
    TTestOptions{.OptimizeFor = EOptimizeFor::Lookup, .ChunkFormat = EChunkFormat::TableVersionedIndexed, .UseIndexedReaderForLookup = true, .UseBlockCacheForIndexedReader = true});

INSTANTIATE_TEST_SUITE_P(
    TVersionedChunkLookupTest,
    TVersionedChunkLookupTest,
    LookupTestOptionsValues,
    [] (const auto& info) {
        return ToString(info.param);
    });

////////////////////////////////////////////////////////////////////////////////

TEST_F(TVersionedChunkLookupTest, IndexedMetadata)
{
    WriteManyRows({
        .OptimizeFor = EOptimizeFor::Lookup,
        .ChunkFormat = EChunkFormat::TableVersionedIndexed,
    });

    auto chunkMeta = WaitForFast(MemoryReader->GetMeta(/*options*/ {}))
        .ValueOrThrow();

    auto versionedChunkMeta = TCachedVersionedChunkMeta::Create(
        /*prepareColumnarMeta*/ false,
        /*memoryTracker*/ nullptr,
        chunkMeta);

    EXPECT_EQ(EChunkFormat::TableVersionedIndexed, FromProto<EChunkFormat>(chunkMeta->format()));

    auto features = FromProto<EChunkFeatures>(chunkMeta->features());
    EXPECT_TRUE((features & EChunkFeatures::IndexedBlockFormat) == EChunkFeatures::IndexedBlockFormat);

    EXPECT_TRUE(versionedChunkMeta->HashTableChunkIndexMeta());
    const auto& hashTableChunkIndexMeta = *versionedChunkMeta->HashTableChunkIndexMeta();
    EXPECT_LT(100, std::ssize(hashTableChunkIndexMeta.BlockMetas));
    const auto* prevSystemBlockMeta = &hashTableChunkIndexMeta.BlockMetas[0];
    for (int i = 1; i < std::ssize(hashTableChunkIndexMeta.BlockMetas); ++i) {
        const auto* currentSystemBlockMeta = &hashTableChunkIndexMeta.BlockMetas[i];
        EXPECT_EQ(prevSystemBlockMeta->BlockIndex + 1, currentSystemBlockMeta->BlockIndex);
        EXPECT_LT(prevSystemBlockMeta->BlockLastKey, currentSystemBlockMeta->BlockLastKey);
        prevSystemBlockMeta = currentSystemBlockMeta;
    }

    const auto& dataBlockMeta = versionedChunkMeta->DataBlockMeta()->data_blocks(0);
    EXPECT_TRUE(!dataBlockMeta.HasExtension(NProto::TSimpleVersionedBlockMeta::block_meta_ext));
    EXPECT_EQ(1, versionedChunkMeta->Misc().block_format_version());
}

////////////////////////////////////////////////////////////////////////////////

template <class TIter>
void FillRandomUniqueSequence(TFastRng64& rng, TIter begin, TIter end, size_t min, size_t max)
{
    YT_VERIFY(end - begin <= static_cast<ssize_t>(max - min));

    if (begin == end) {
        return;
    }

    YT_VERIFY(min < max);

    TIter current = begin;

    do {
        while (current < end) {
            *current++ = rng.Uniform(min, max);
        }

        std::sort(begin, end);
        current = std::unique(begin, end);
    } while (current < end);
}

TSharedRange<size_t> GetRandomUniqueSequence(TFastRng64& rng, size_t length, size_t min, size_t max)
{
    std::vector<ui64> sequence(length);
    FillRandomUniqueSequence(rng, sequence.begin(), sequence.end(), min, max);
    return MakeSharedRange(std::move(sequence));
}

const TStringBuf Letters("ABCDEFGHIJKLMNOPQRSTUVWXYZ");

struct TRandomValueGenerator
{
    TFastRng64& Rng;
    TRowBufferPtr RowBuffer_;
    i64 DomainSize;

    static constexpr int NullRatio = 30;

    TUnversionedValue GetRandomValue(ESimpleLogicalValueType type)
    {
        YT_VERIFY(DomainSize > 0);

        switch (type) {
            case ESimpleLogicalValueType::Int8:
                return MakeUnversionedInt64Value(static_cast<i8>(Rng.Uniform(-DomainSize, DomainSize)));
            case ESimpleLogicalValueType::Int16:
                return MakeUnversionedInt64Value(static_cast<i16>(Rng.Uniform(-DomainSize, DomainSize)));
            case ESimpleLogicalValueType::Int32:
                return MakeUnversionedInt64Value(static_cast<i32>(Rng.Uniform(-DomainSize, DomainSize)));
            case ESimpleLogicalValueType::Interval:
            case ESimpleLogicalValueType::Int64:
                return MakeUnversionedInt64Value(Rng.Uniform(-DomainSize, DomainSize));

            case ESimpleLogicalValueType::Uint8:
                return MakeUnversionedUint64Value(static_cast<ui8>(Rng.Uniform(DomainSize, 2 * DomainSize)));
            case ESimpleLogicalValueType::Uint16:
                return MakeUnversionedUint64Value(static_cast<ui16>(Rng.Uniform(DomainSize, 2 * DomainSize)));
            case ESimpleLogicalValueType::Uint32:
                return MakeUnversionedUint64Value(static_cast<ui32>(Rng.Uniform(DomainSize, 2 * DomainSize)));
            case ESimpleLogicalValueType::Date:
            case ESimpleLogicalValueType::Datetime:
            case ESimpleLogicalValueType::Timestamp:
            case ESimpleLogicalValueType::Uint64:
                return MakeUnversionedUint64Value(Rng.Uniform(DomainSize, 2 * DomainSize));

            case ESimpleLogicalValueType::Utf8:
            case ESimpleLogicalValueType::String: {
                static constexpr int MaxStringLength = 200;
                auto length = Rng.Uniform(std::min<i64>(DomainSize, MaxStringLength));

                char* data = RowBuffer_->GetPool()->AllocateUnaligned(length);
                for (size_t index = 0; index < length; ++index) {
                    data[index] = Letters[Rng.Uniform(Letters.size())];
                }

                return MakeUnversionedStringValue(TStringBuf(data, length));
            }

            case ESimpleLogicalValueType::Json: {
                static constexpr int MaxStringLength = 200;
                auto length = Rng.Uniform(std::min<i64>(DomainSize, MaxStringLength));

                TStringBuilder builder;
                builder.AppendString("{\"key\": \"");
                for (size_t index = 0; index < length; ++index) {
                    builder.AppendChar(Letters[Rng.Uniform(Letters.size())]);
                }
                builder.AppendString("\"}");

                auto payload = builder.Flush();
                auto data = RowBuffer_->GetPool()->AllocateUnaligned(payload.size());
                memcpy(data, payload.data(), payload.size());

                return MakeUnversionedStringValue(TStringBuf(data, payload.size()));
            }

            case ESimpleLogicalValueType::Any: {
                static constexpr int MaxStringLength = 200;
                auto length = Rng.Uniform(std::min<i64>(DomainSize, MaxStringLength));

                TStringBuilder builder;
                builder.AppendString("{key = \"");
                for (size_t index = 0; index < length; ++index) {
                    builder.AppendChar(Letters[Rng.Uniform(Letters.size())]);
                }
                builder.AppendString("\"}");

                auto payload = builder.Flush();
                auto data = RowBuffer_->GetPool()->AllocateUnaligned(payload.size());
                memcpy(data, payload.data(), payload.size());

                return MakeUnversionedAnyValue(TStringBuf(data, payload.size()));
            }

            case ESimpleLogicalValueType::Double:
                return MakeUnversionedDoubleValue(Rng.GenRandReal1() * DomainSize);

            case ESimpleLogicalValueType::Float:
                // NB: Avoid precision issues.
                return MakeUnversionedDoubleValue(Rng.Uniform(65536) / 256.0);

            case ESimpleLogicalValueType::Boolean:
                return MakeUnversionedBooleanValue(static_cast<bool>(Rng.Uniform(2)));

            case ESimpleLogicalValueType::Uuid: {
                static constexpr int Length = 16;

                char* data = RowBuffer_->GetPool()->AllocateUnaligned(Length);
                for (size_t index = 0; index < Length; ++index) {
                    data[index] = static_cast<char>(Rng.Uniform(256));
                }

                return MakeUnversionedStringValue(TStringBuf(data, Length));
            }

            default:
                YT_ABORT();
        }
    }

    TUnversionedValue GetRandomNullableValue(ESimpleLogicalValueType type)
    {
        return Rng.Uniform(NullRatio) > 0
            ? GetRandomValue(type)
            : MakeUnversionedNullValue();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TVersionedChunksHeavyTestBase
    : public ::testing::Test
{
protected:
    const TRowBufferPtr RowBuffer_ = New<TRowBuffer>();

    const std::vector<TColumnSchema> ColumnSchemas_{
        TColumnSchema("k0", EValueType::Int64).SetSortOrder(ESortOrder::Ascending),
        TColumnSchema("k1", EValueType::Uint64).SetSortOrder(ESortOrder::Ascending),
        TColumnSchema("k2", EValueType::String).SetSortOrder(ESortOrder::Ascending),
        TColumnSchema("k3", EValueType::Double).SetSortOrder(ESortOrder::Ascending),
        TColumnSchema("k4", EValueType::Boolean).SetSortOrder(ESortOrder::Ascending),
        TColumnSchema("k5", ESimpleLogicalValueType::Float).SetSortOrder(ESortOrder::Ascending),

        TColumnSchema("v1", EValueType::Int64).SetAggregate(std::string("min")),
        TColumnSchema("v2", EValueType::Int64),
        TColumnSchema("v3", EValueType::Uint64),
        TColumnSchema("v4", EValueType::String),
        TColumnSchema("v5", EValueType::Double),
        TColumnSchema("v6", ESimpleLogicalValueType::Float),
        TColumnSchema("v7", EValueType::Boolean),
    };

    std::deque<std::string> StringData_;

    const std::vector<TVersionedRow> InitialRows_ = CreateRows();

    TFastRng64 Rng_{42};

    IBlockCachePtr SystemBlockCache_;

    virtual TTestOptions GetTestOptions() = 0;

    void ResetSystemBlockCache()
    {
        auto systemBlockCacheConfig = New<TBlockCacheConfig>();
        systemBlockCacheConfig->HashTableChunkIndex->Capacity = 10_MB;
        SystemBlockCache_ = CreateClientBlockCache(
            systemBlockCacheConfig,
            EBlockType::HashTableChunkIndex,
            GetNullMemoryUsageTracker());
        YT_VERIFY(SystemBlockCache_->IsBlockTypeActive(EBlockType::HashTableChunkIndex));
    }

    IChunkReaderPtr CreateChunk(
        TRange<TVersionedRow> initialRows,
        TTableSchemaPtr writeSchema)
    {
        auto memoryWriter = New<TMemoryWriter>();

        auto testOptions = GetTestOptions();

        auto config = New<TChunkWriterConfig>();
        // NB: This is kinda important for indexed format to have BlockSize larger than SectorSize.
        config->BlockSize = testOptions.ChunkFormat == EChunkFormat::TableVersionedIndexed
            ? THashTableChunkIndexFormatDetail::SectorSize + 1
            : 4_KB;
        config->MaxSegmentValueCount = 128;
        config->SampleRate = 0.0;
        config->EnableSegmentMetaInBlocks = true;
        config->EnableColumnMetaInChunkMeta = !testOptions.UseNewReader;
        config->Postprocess();

        auto options = New<TChunkWriterOptions>();
        options->OptimizeFor = testOptions.OptimizeFor;
        options->ChunkFormat = testOptions.ChunkFormat;
        options->Postprocess();

        auto chunkWriter = CreateVersionedChunkWriter(
            config,
            options,
            writeSchema,
            memoryWriter,
            /*writeBlocksOptions*/ {});

        Y_UNUSED(chunkWriter->Write(initialRows));
        EXPECT_TRUE(WaitForFast(chunkWriter->Close()).IsOK());

        return CreateMemoryReader(
            memoryWriter->GetChunkMeta(),
            memoryWriter->GetBlocks());
    }

    void TestRangeReader(
        TRange<TVersionedRow> initialRows,
        IChunkReaderPtr memoryReader,
        TTableSchemaPtr writeSchema,
        TTableSchemaPtr readSchema,
        TSharedRange<TRowRange> ranges,
        TColumnFilter columnFilter,
        TTimestamp timestamp,
        bool produceAllVersions)
    {
        auto memoryPool = TChunkedMemoryPool();

        auto expectedRows = CreateExpectedRows(
            initialRows,
            writeSchema,
            readSchema,
            ranges,
            timestamp,
            columnFilter,
            GetTestOptions().UseNewReader,
            &memoryPool);

        auto chunkMeta = WaitFor(memoryReader->GetMeta(/*options*/ {})
            .Apply(BIND(
                &(GetTestOptions().CompressBlockLastKeys
                    ? TCachedVersionedChunkMeta::CreateWithCompressedBlockLastKeys
                    : TCachedVersionedChunkMeta::Create),
                /*prepareColumnarMeta*/ false,
                /*memoryTracker*/ nullptr)))
            .ValueOrThrow();

        auto chunkState = New<TChunkState>(TChunkState{
            .BlockCache = GetNullBlockCache(),
            .TableSchema = readSchema,
            .ChunkColumnMapping = New<TChunkColumnMapping>(readSchema, chunkMeta->ChunkSchema()),
        });

        YT_VERIFY(!GetTestOptions().UseIndexedReaderForLookup);

        IVersionedReaderPtr versionedReader;
        if (GetTestOptions().UseNewReader) {
            auto blockCache = GetPreloadedBlockCache(memoryReader);
            TBlockProvider blockProvider{memoryReader->GetChunkId(), blockCache};
            chunkMeta->GetPreparedChunkMeta(&blockProvider);

            auto createBlockWindowManagerFactory = GetTestOptions().SkipValueBlocksForMissingKeys
                ? NColumnarChunkFormat::CreateSimpleAsyncBlockWindowManagerFactory
                : NColumnarChunkFormat::CreateAsyncBlockWindowManagerFactory;

            auto blockManagerFactory = GetTestOptions().CacheBased
                ? NColumnarChunkFormat::CreateSyncBlockWindowManagerFactory(
                    CreateDisposingBlockCache(blockCache),
                    chunkMeta,
                    memoryReader->GetChunkId())
                : createBlockWindowManagerFactory(
                    TChunkReaderConfig::GetDefault(),
                    memoryReader,
                    chunkState->BlockCache,
                    /*chunkReadOptions*/ {},
                    chunkMeta,
                    nullptr,
                    std::nullopt);

            versionedReader = NColumnarChunkFormat::CreateVersionedChunkReader(
                ranges,
                timestamp,
                chunkMeta,
                readSchema,
                columnFilter,
                chunkState->ChunkColumnMapping,
                blockManagerFactory,
                produceAllVersions,
                nullptr,
                nullptr,
                nullptr,
                GetTestOptions().SkipValueBlocksForMissingKeys);
        } else {
            if (GetTestOptions().CacheBased) {
                chunkState->BlockCache = GetPreloadedBlockCache(memoryReader);
                versionedReader = CreateCacheBasedVersionedChunkReader(
                    CreateColumnEvaluatorCache(New<NQueryClient::TColumnEvaluatorCacheConfig>()),
                    memoryReader->GetChunkId(),
                    std::move(chunkState),
                    std::move(chunkMeta),
                    /*chunkReadOptions*/ {},
                    ranges,
                    columnFilter,
                    timestamp,
                    produceAllVersions);
            } else {
                versionedReader = CreateVersionedChunkReader(
                    CreateColumnEvaluatorCache(New<NQueryClient::TColumnEvaluatorCacheConfig>()),
                    TChunkReaderConfig::GetDefault(),
                    memoryReader,
                    std::move(chunkState),
                    std::move(chunkMeta),
                    /*chunkReadOptions*/ {},
                    ranges,
                    columnFilter,
                    timestamp,
                    produceAllVersions);
            }
        }

        CheckResult(std::move(expectedRows), versionedReader, true);
    }

    void TestRangeReader(
        TRange<TVersionedRow> initialRows,
        IChunkReaderPtr memoryReader,
        TTableSchemaPtr writeSchema,
        TTableSchemaPtr readSchema,
        TLegacyOwningKey lowerKey,
        TLegacyOwningKey upperKey,
        TTimestamp timestamp,
        bool produceAllVersions)
    {
        TestRangeReader(
            initialRows,
            memoryReader,
            writeSchema,
            readSchema,
            MakeSingletonRowRange(lowerKey, upperKey),
            TColumnFilter(),
            timestamp,
            produceAllVersions);
    }

    void TestLookupReader(
        TRange<TVersionedRow> initialRows,
        IChunkReaderPtr memoryReader,
        TChunkLookupHashTablePtr lookupHashTable,
        TTableSchemaPtr writeSchema,
        TTableSchemaPtr readSchema,
        TSharedRange<TUnversionedRow> lookupKeys,
        TColumnFilter columnFilter,
        TTimestamp timestamp,
        bool produceAllVersions)
    {
        auto memoryPool = TChunkedMemoryPool();

        auto expectedRows = CreateExpectedRows(
            initialRows,
            writeSchema,
            readSchema,
            lookupKeys,
            timestamp,
            columnFilter,
            GetTestOptions().UseNewReader,
            &memoryPool);

        auto chunkMeta = WaitFor(memoryReader->GetMeta(/*options*/ {})
            .Apply(BIND(
                &(GetTestOptions().CompressBlockLastKeys
                    ? TCachedVersionedChunkMeta::CreateWithCompressedBlockLastKeys
                    : TCachedVersionedChunkMeta::Create),
                /*prepareColumnarMeta*/ false,
                /*memoryTracker*/ nullptr)))
            .ValueOrThrow();

        auto chunkState = New<TChunkState>(TChunkState{
            .BlockCache = GetNullBlockCache(),
            .LookupHashTable = lookupHashTable,
            .TableSchema = readSchema,
            .ChunkColumnMapping = New<TChunkColumnMapping>(readSchema, chunkMeta->ChunkSchema()),
        });

        YT_VERIFY(!GetTestOptions().UseNewReader || !GetTestOptions().UseIndexedReaderForLookup);

        IVersionedReaderPtr versionedReader;
        if (GetTestOptions().UseNewReader) {
            auto blockCache = GetPreloadedBlockCache(memoryReader);
            TBlockProvider blockProvider{memoryReader->GetChunkId(), blockCache};
            chunkMeta->GetPreparedChunkMeta(&blockProvider);

            auto createBlockWindowManagerFactory = GetTestOptions().SkipValueBlocksForMissingKeys
                ? NColumnarChunkFormat::CreateSimpleAsyncBlockWindowManagerFactory
                : NColumnarChunkFormat::CreateAsyncBlockWindowManagerFactory;

            auto blockManagerFactory = GetTestOptions().CacheBased
                ? NColumnarChunkFormat::CreateSyncBlockWindowManagerFactory(
                    CreateDisposingBlockCache(blockCache),
                    chunkMeta,
                    memoryReader->GetChunkId())
                : createBlockWindowManagerFactory(
                    TChunkReaderConfig::GetDefault(),
                    memoryReader,
                    chunkState->BlockCache,
                    /*chunkReadOptions*/ {},
                    chunkMeta,
                    nullptr,
                    std::nullopt);

            if (chunkState->LookupHashTable) {

                auto keysWithHints = NColumnarChunkFormat::BuildKeyHintsUsingLookupTable(
                    *chunkState->LookupHashTable,
                    lookupKeys);

                versionedReader = NColumnarChunkFormat::CreateVersionedChunkReader(
                    std::move(keysWithHints),
                    timestamp,
                    chunkMeta,
                    readSchema,
                    columnFilter,
                    chunkState->ChunkColumnMapping,
                    blockManagerFactory,
                    produceAllVersions,
                    nullptr,
                    nullptr,
                    nullptr,
                    GetTestOptions().SkipValueBlocksForMissingKeys);
            } else {
                versionedReader = NColumnarChunkFormat::CreateVersionedChunkReader(
                    lookupKeys,
                    timestamp,
                    chunkMeta,
                    readSchema,
                    columnFilter,
                    chunkState->ChunkColumnMapping,
                    blockManagerFactory,
                    produceAllVersions);
            }
        } else if (GetTestOptions().UseIndexedReaderForLookup) {
            auto blockCache = GetTestOptions().UseBlockCacheForIndexedReader
                ? SystemBlockCache_
                : GetNullBlockCache();

            auto controller = CreateChunkIndexReadController(
                /*chunkId*/ TGuid::Create(),
                columnFilter,
                std::move(chunkMeta),
                lookupKeys,
                TKeyComparer(),
                readSchema,
                timestamp,
                produceAllVersions,
                blockCache,
                /*testingOptions*/ std::nullopt);

            auto chunkFragmentReader = New<TMockChunkFragmentReader>(memoryReader);
            versionedReader = CreateIndexedVersionedChunkReader(
                /*chunkReadOptions*/ {},
                std::move(controller),
                memoryReader,
                std::move(chunkFragmentReader));
        } else {
            if (GetTestOptions().CacheBased) {
                chunkState->BlockCache = GetPreloadedBlockCache(memoryReader);
                versionedReader = CreateCacheBasedVersionedChunkReader(
                    CreateColumnEvaluatorCache(New<NQueryClient::TColumnEvaluatorCacheConfig>()),
                    memoryReader->GetChunkId(),
                    std::move(chunkState),
                    std::move(chunkMeta),
                    /*chunkReadOptions*/ {},
                    lookupKeys,
                    columnFilter,
                    timestamp,
                    produceAllVersions);
            } else {
                versionedReader = CreateVersionedChunkReader(
                    CreateColumnEvaluatorCache(New<NQueryClient::TColumnEvaluatorCacheConfig>()),
                    TChunkReaderConfig::GetDefault(),
                    memoryReader,
                    std::move(chunkState),
                    std::move(chunkMeta),
                    /*chunkReadOptions*/ {},
                    lookupKeys,
                    columnFilter,
                    timestamp,
                    produceAllVersions);
            }
        }

        EXPECT_TRUE(WaitForFast(versionedReader->Open()).IsOK());
        EXPECT_TRUE(WaitForFast(versionedReader->GetReadyEvent()).IsOK());

        CheckResult(std::move(expectedRows), versionedReader);
    }

    TChunkLookupHashTablePtr BuildLookupHashTable(IChunkReaderPtr memoryReader, TTableSchemaPtr tableSchema)
    {
        auto blockCache = GetPreloadedBlockCache(memoryReader);

        auto chunkMeta = WaitFor(memoryReader->GetMeta(/*options*/ {})
            .Apply(BIND(
                &TCachedVersionedChunkMeta::Create,
                /*prepareColumnarMeta*/ false,
                /*memoryTracker*/ nullptr)))
            .ValueOrThrow();

        return CreateChunkLookupHashTable(
            memoryReader->GetChunkId(),
            0,
            chunkMeta->DataBlockMeta()->data_blocks_size(),
            blockCache,
            chunkMeta,
            tableSchema,
            {});
    }

    std::string NextStringValue(std::vector<char>& value)
    {
        int index = value.size() - 1;
        while (index >= 0) {
            if (value[index] < 'z') {
                ++value[index];
                return std::string(value.data(), value.size());
            } else {
                value[index] = 'a';
                --index;
            }
        }
        YT_ABORT();
    }

    std::vector<TVersionedRow> CreateRows(int rowCount = 10000)
    {
        std::vector<char> stringValue(100, 'a');
        srand(0);

        std::vector<TTimestamp> timestamps = {10_ts, 20_ts, 30_ts, 40_ts, 50_ts, 60_ts, 70_ts, 80_ts, 90_ts};

        std::vector<TVersionedRow> rows;
        rows.reserve(rowCount);
        TVersionedRowBuilder builder(RowBuffer_);

        for (int rowIndex = 0; rowIndex < rowCount; ++rowIndex) {
            Shuffle(timestamps.begin(), timestamps.end());
            int deleteTimestampCount = std::rand() % 3;
            std::vector<TTimestamp> deleteTimestamps(timestamps.begin(), timestamps.begin() + deleteTimestampCount);
            for (auto timestamp : deleteTimestamps) {
                builder.AddDeleteTimestamp(timestamp);
            }

            std::vector<TTimestamp> writeTimestamps(
                timestamps.begin() + deleteTimestampCount,
                timestamps.begin() + deleteTimestampCount + 3);

            for (int id = 0; id < std::ssize(ColumnSchemas_); ++id) {
                const auto& columnSchema = ColumnSchemas_[id];
                if (columnSchema.SortOrder()) {
                    TUnversionedValue value{};

                    switch (columnSchema.CastToV1Type()) {
                        case ESimpleLogicalValueType::Int64:
                            value = MakeUnversionedInt64Value(-10 + (rowIndex / 16), id);
                            break;
                        case ESimpleLogicalValueType::Uint64:
                            value = MakeUnversionedUint64Value((rowIndex / 8) * 128, id);
                            break;
                        case ESimpleLogicalValueType::String:
                            if (rowIndex / 4 == 0) {
                                StringData_.push_back(NextStringValue(stringValue));
                            }
                            value = MakeUnversionedStringValue(StringData_.back(), id);
                            break;
                        case ESimpleLogicalValueType::Double:
                            value = MakeUnversionedDoubleValue((rowIndex / 2.0) * 3.14, id);
                            break;
                        case ESimpleLogicalValueType::Boolean:
                            value = MakeUnversionedBooleanValue(rowIndex % 2 == 1, id);
                            break;
                        case ESimpleLogicalValueType::Float:
                            value = MakeUnversionedDoubleValue(static_cast<float>((rowIndex / 2.0) * 3.14), id);
                            break;

                        default:
                            YT_ABORT();
                    }

                    builder.AddKey(value);
                } else {
                    for (int i = 0; i < std::rand() % 3; ++i) {
                        TVersionedValue value{};

                        switch (columnSchema.CastToV1Type()) {
                            case ESimpleLogicalValueType::Int64:
                                value = MakeVersionedInt64Value(
                                    -10 + (rowIndex / 16) + i,
                                    writeTimestamps[i],
                                    id,
                                    i % 2 == 1 && columnSchema.Aggregate()
                                        ? EValueFlags::Aggregate
                                        : EValueFlags::None);
                                break;
                            case ESimpleLogicalValueType::Uint64:
                                value = MakeVersionedUint64Value(rowIndex * 10 + i, writeTimestamps[i], id);
                                break;
                            case ESimpleLogicalValueType::String:
                                value = MakeVersionedStringValue(StringData_.back(), writeTimestamps[i], id);
                                break;
                            case ESimpleLogicalValueType::Double:
                                value = MakeVersionedDoubleValue(rowIndex * 3.14 + i, writeTimestamps[i], id);
                                break;
                            case ESimpleLogicalValueType::Boolean:
                                value = MakeVersionedBooleanValue(i % 2 == 1, writeTimestamps[i], id);
                                break;
                            case ESimpleLogicalValueType::Float:
                                value = MakeVersionedDoubleValue(static_cast<float>(rowIndex * 3.14 + i), writeTimestamps[i], id);
                                break;

                            default:
                                YT_ABORT();
                        }

                        builder.AddValue(value);
                    }
                }
            }

            rows.push_back(builder.FinishRow());
        }

        return rows;
    }

    std::vector<int> BuildIdMapping(
        const TTableSchemaPtr& writeSchema,
        const TTableSchemaPtr& readSchema,
        const TColumnFilter& columnFilter)
    {
        std::vector<int> idMapping(writeSchema->GetColumnCount(), -1);
        for (int i = 0; i < writeSchema->GetColumnCount(); ++i) {
            const auto& writeColumnSchema = writeSchema->Columns()[i];
            for (int j = 0; j < readSchema->GetColumnCount(); ++j) {
                const auto& readColumnSchema = readSchema->Columns()[j];
                if (writeColumnSchema.Name() == readColumnSchema.Name() && columnFilter.ContainsIndex(j)) {
                    idMapping[i] = j;
                }
            }
        }
        return idMapping;
    }

    TVersionedValue EncodeVersionedAnyValueIfNeeded(
        TVersionedValue value,
        TRange<TColumnSchema> readSchemaColumns,
        TChunkedMemoryPool* memoryPool)
    {
        auto encodeVersionedAnyValue = [] (TVersionedValue value, TChunkedMemoryPool* memoryPool) -> TVersionedValue {
            YT_VERIFY(value.Flags == EValueFlags::Aggregate || value.Flags == EValueFlags::None);
            auto flags = value.Flags;
            value.Flags = EValueFlags::None;
            auto result = MakeVersionedValue(EncodeUnversionedAnyValue(TUnversionedValue(value), memoryPool), value.Timestamp);
            result.Flags = flags;
            return result;
        };

        return readSchemaColumns[value.Id].GetWireType() == EValueType::Any
            ? encodeVersionedAnyValue(value, memoryPool)
            : value;
    }

    bool CreateExpectedRow(
        TVersionedRowBuilder* builder,
        TVersionedRow row,
        TTimestamp timestamp,
        TRange<int> idMapping,
        TRange<TColumnSchema> readSchemaColumns,
        TChunkedMemoryPool* memoryPool)
    {
        if (timestamp == AllCommittedTimestamp) {
            for (auto timestamp : row.DeleteTimestamps()) {
                builder->AddDeleteTimestamp(timestamp);
            }

            for (auto value : row.Values()) {
                if (idMapping[value.Id] > 0) {
                    value.Id = idMapping[value.Id];
                    builder->AddValue(EncodeVersionedAnyValueIfNeeded(value, readSchemaColumns, memoryPool));
                }
            }
        } else {
            // Find delete timestamp.
            auto deleteTimestamp = NullTimestamp;
            for (auto currentTimestamp : row.DeleteTimestamps()) {
                if (currentTimestamp <= timestamp) {
                    deleteTimestamp = std::max(currentTimestamp, deleteTimestamp);
                }
            }
            if (deleteTimestamp != NullTimestamp) {
                builder->AddDeleteTimestamp(deleteTimestamp);
            }

            auto writeTimestamp = NullTimestamp;
            for (auto currentTimestamp : row.WriteTimestamps()) {
                if (currentTimestamp <= timestamp && currentTimestamp > deleteTimestamp) {
                    writeTimestamp = std::max(currentTimestamp, writeTimestamp);
                    builder->AddWriteTimestamp(currentTimestamp);
                }
            }

            if (deleteTimestamp == NullTimestamp && writeTimestamp == NullTimestamp) {
                // Row didn't exist at this timestamp.
                return false;
            }

            // Assume that equal ids are adjacent.
            int lastUsedId = -1;
            for (auto value : row.Values()) {
                if (idMapping[value.Id] > 0 && value.Timestamp <= timestamp && value.Timestamp > deleteTimestamp) {
                    auto targetId = idMapping[value.Id];
                    if (targetId != lastUsedId || readSchemaColumns[targetId].Aggregate()) {
                        value.Id = targetId;
                        builder->AddValue(EncodeVersionedAnyValueIfNeeded(value, readSchemaColumns, memoryPool));
                        lastUsedId = targetId;
                    }
                }
            }
        }

        return true;
    }

    std::vector<TVersionedRow> CreateExpectedRows(
        TRange<TVersionedRow> rows,
        const TTableSchemaPtr& writeSchema,
        const TTableSchemaPtr& readSchema,
        const TSharedRange<TRowRange>& ranges,
        TTimestamp timestamp,
        const TColumnFilter& columnFilter,
        bool considerColumnFilterForKeys,
        TChunkedMemoryPool* memoryPool)
    {
        YT_VERIFY(writeSchema->GetKeyColumnCount() <= readSchema->GetKeyColumnCount());

        if (ranges.empty()) {
            return {};
        }

        std::vector<TVersionedRow> expectedRows;

        auto tableKeyColumnCount = readSchema->GetKeyColumnCount();

        auto keyColumnIndexes = NColumnarChunkFormat::ExtractKeyColumnIndexes(columnFilter, tableKeyColumnCount, false);

        auto idMapping = BuildIdMapping(writeSchema, readSchema, columnFilter);

        const auto* currentRange = ranges.begin();

        std::vector<EValueType> columnWireTypes;
        columnWireTypes.reserve(readSchema->GetKeyColumnCount());
        for (int i = 0; i < readSchema->GetKeyColumnCount(); ++i) {
            columnWireTypes.push_back(readSchema->Columns()[i].GetWireType());
        }

        std::vector<TUnversionedValue> key(readSchema->GetKeyColumnCount());

        for (int i = 0; i < readSchema->GetKeyColumnCount(); ++i) {
            key[i] = MakeUnversionedSentinelValue(EValueType::Null, i);
        }

        TVersionedRowBuilder builder(RowBuffer_, timestamp == AllCommittedTimestamp);

        for (auto row : rows) {
            YT_VERIFY(row.GetKeyCount() <= readSchema->GetKeyColumnCount());
            for (int i = 0; i < row.GetKeyCount() && i < readSchema->GetKeyColumnCount(); ++i) {
                auto actualType = row.Keys()[i].Type;
                YT_VERIFY(actualType == columnWireTypes[i] || actualType == EValueType::Null);

                key[i] = row.Keys()[i];
            }

            while (CompareValueRanges(TRange(key), currentRange->second.Elements()) >= 0) {
                ++currentRange;
                if (currentRange == ranges.end()) {
                    return expectedRows;
                }
            }

            if (CompareValueRanges(TRange(key), currentRange->first.Elements()) < 0) {
                continue;
            }

            if (considerColumnFilterForKeys) {
                for (auto keyColumnIndex : keyColumnIndexes) {
                    builder.AddKey(key[keyColumnIndex]);
                }
            } else {
                for (const auto& value : key) {
                    builder.AddKey(value);
                }
            }

            if (CreateExpectedRow(&builder, row, timestamp, idMapping, readSchema->Columns(), memoryPool)) {
                expectedRows.push_back(builder.FinishRow());
            } else {
                // Finish row to reset builder.
                builder.FinishRow();
            }
        }

        return expectedRows;
    }

    std::vector<TVersionedRow> CreateExpectedRows(
        TRange<TVersionedRow> rows,
        const TTableSchemaPtr& writeSchema,
        const TTableSchemaPtr& readSchema,
        const TSharedRange<TUnversionedRow>& keys,
        TTimestamp timestamp,
        const TColumnFilter& columnFilter,
        bool considerColumnFilterForKeys,
        TChunkedMemoryPool* memoryPool)
    {
        YT_VERIFY(writeSchema->GetKeyColumnCount() <= readSchema->GetKeyColumnCount());
        int keyColumnCount = writeSchema->GetKeyColumnCount();

        std::vector<TVersionedRow> expectedRows;
        expectedRows.reserve(keys.size());

        auto tableKeyColumnCount = readSchema->GetKeyColumnCount();

        auto keyColumnIndexes = NColumnarChunkFormat::ExtractKeyColumnIndexes(columnFilter, tableKeyColumnCount, true);

        auto idMapping = BuildIdMapping(writeSchema, readSchema, columnFilter);

        auto rowsIt = rows.begin();

        TVersionedRowBuilder builder(RowBuffer_, timestamp == AllCommittedTimestamp);

        for (auto key : keys) {
            rowsIt = ExponentialSearch(rowsIt, rows.end(), [&] (auto rowsIt) {
                return CompareValueRanges(rowsIt->Keys(), key.FirstNElements(keyColumnCount)) < 0;
            });

            bool nullPadding = true;
            for (auto paddedKeyValue = key.Begin() + keyColumnCount; paddedKeyValue != key.End(); ++paddedKeyValue) {
                if (paddedKeyValue->Type != EValueType::Null) {
                    nullPadding = false;
                }
            }

            if (rowsIt != rows.end() &&
                nullPadding &&
                CompareValueRanges(rowsIt->Keys(), key.FirstNElements(keyColumnCount)) == 0)
            {
                if (considerColumnFilterForKeys) {
                    for (auto keyColumnIndex : keyColumnIndexes) {
                        builder.AddKey(key[keyColumnIndex]);
                    }
                } else {
                    for (const auto& value : key) {
                        builder.AddKey(value);
                    }
                }

                if (CreateExpectedRow(&builder, *rowsIt, timestamp, idMapping, readSchema->Columns(), memoryPool)) {
                    expectedRows.push_back(builder.FinishRow());
                } else {
                    // Finish row to reset builder.
                    builder.FinishRow();
                    expectedRows.push_back(TVersionedRow());
                }
            } else {
                expectedRows.push_back(TVersionedRow());
            }
        }

        return expectedRows;
    }

    void DoFullScanCompaction()
    {
        auto writeSchema = New<TTableSchema>(ColumnSchemas_);
        auto readSchema = New<TTableSchema>(ColumnSchemas_);

        auto memoryChunkReader = CreateChunk(
            InitialRows_,
            writeSchema);

        TestRangeReader(
            InitialRows_,
            memoryChunkReader,
            writeSchema,
            readSchema,
            MinKey(),
            MaxKey(),
            AllCommittedTimestamp,
            /*produceAllVersions*/ true);
    }

    void DoTimestampFullScanExtraKeyColumn(TTimestamp timestamp)
    {
        auto writeSchema = New<TTableSchema>(ColumnSchemas_);

        auto memoryChunkReader = CreateChunk(
            InitialRows_,
            writeSchema);

        auto columnSchemas = ColumnSchemas_;
        auto it = std::find_if(columnSchemas.begin(), columnSchemas.end(), [] (const TColumnSchema& schema) {
            return !schema.SortOrder();
        });
        columnSchemas.insert(it, TColumnSchema("extraKey", EValueType::Boolean).SetSortOrder(ESortOrder::Ascending));

        auto readSchema = New<TTableSchema>(columnSchemas);

        TestRangeReader(
            InitialRows_,
            memoryChunkReader,
            writeSchema,
            readSchema,
            MinKey(),
            MaxKey(),
            timestamp,
            /*produceAllVersions*/ false);
    }

    void DoEmptyReadWideSchema()
    {
        auto writeSchema = New<TTableSchema>(ColumnSchemas_);

        auto memoryChunkReader = CreateChunk(
            InitialRows_,
            writeSchema);

        auto columnSchemas = ColumnSchemas_;
        auto it = std::find_if(columnSchemas.begin(), columnSchemas.end(), [] (const TColumnSchema& schema) {
            return !schema.SortOrder();
        });
        columnSchemas.insert(it, TColumnSchema("extraKey", EValueType::Boolean).SetSortOrder(ESortOrder::Ascending));
        auto readSchema = New<TTableSchema>(columnSchemas);

        TUnversionedOwningRowBuilder lowerKeyBuilder;
        for (const auto& value : InitialRows_[1].Keys()) {
            lowerKeyBuilder.AddValue(value);
        }
        lowerKeyBuilder.AddValue(MakeUnversionedBooleanValue(false));
        auto lowerKey = lowerKeyBuilder.FinishRow();

        TUnversionedOwningRowBuilder upperKeyBuilder;
        for (const auto& value : InitialRows_[1].Keys()) {
            upperKeyBuilder.AddValue(value);
        }
        upperKeyBuilder.AddValue(MakeUnversionedBooleanValue(true));
        auto upperKey = upperKeyBuilder.FinishRow();

        TestRangeReader(
            InitialRows_,
            memoryChunkReader,
            writeSchema,
            readSchema,
            lowerKey,
            upperKey,
            25_ts,
            /*produceAllVersions*/ false);
    }

    void DoGroupsLimitsAndSchemaChange()
    {
        auto writeColumnSchemas = ColumnSchemas_;
        writeColumnSchemas[5].SetGroup("G1");
        writeColumnSchemas[9].SetGroup("G1");

        writeColumnSchemas[6].SetGroup("G2");
        writeColumnSchemas[7].SetGroup("G2");
        writeColumnSchemas[8].SetGroup("G2");
        auto writeSchema = New<TTableSchema>(writeColumnSchemas);

        auto readColumnSchemas = ColumnSchemas_;
        readColumnSchemas.erase(readColumnSchemas.begin() + 7, readColumnSchemas.end());
        readColumnSchemas.insert(readColumnSchemas.end(), TColumnSchema("extraValue", EValueType::Boolean));
        auto readSchema = New<TTableSchema>(readColumnSchemas);

        auto lowerRowIndex = InitialRows_.size() / 3;
        auto lowerKey = ToOwningKey(InitialRows_[lowerRowIndex]);

        auto upperRowIndex = InitialRows_.size() - 1;
        auto upperKey = ToOwningKey(InitialRows_[upperRowIndex]);

        auto memoryChunkReader = CreateChunk(
            InitialRows_,
            writeSchema);

        TestRangeReader(
            InitialRows_,
            memoryChunkReader,
            writeSchema,
            readSchema,
            lowerKey,
            upperKey,
            SyncLastCommittedTimestamp,
            /*produceAllVersions*/ false);
    }

    void DoAlterExtraKeyColumns()
    {
        auto writeSchema = New<TTableSchema>(ColumnSchemas_);

        auto readColumnSchemas = ColumnSchemas_;
        auto it = std::find_if(readColumnSchemas.begin(), readColumnSchemas.end(), [] (const TColumnSchema& schema) {
            return !schema.SortOrder();
        });
        for (int extraKeyIndex = 10; extraKeyIndex >= 0; --extraKeyIndex) {
            it = readColumnSchemas.insert(
                it,
                TColumnSchema(Format("extraKey%v", extraKeyIndex), EValueType::Int64, ESortOrder::Ascending));
        }
        auto readSchema = New<TTableSchema>(std::move(readColumnSchemas));

        auto memoryChunkReader = CreateChunk(
            InitialRows_,
            writeSchema);

        TestRangeReader(
            InitialRows_,
            memoryChunkReader,
            writeSchema,
            readSchema,
            MinKey(),
            MaxKey(),
            SyncLastCommittedTimestamp,
            /*produceAllVersions*/ false);
    }

    void DoAlterExtraValueColumns()
    {
        auto writeSchema = New<TTableSchema>(ColumnSchemas_);

        auto readColumnSchemas = ColumnSchemas_;
        for (int extraKeyIndex = 0; extraKeyIndex < 10; ++extraKeyIndex) {
            readColumnSchemas.emplace_back(
                Format("extraKey%v", extraKeyIndex),
                EValueType::Int64);
        }
        auto readSchema = New<TTableSchema>(std::move(readColumnSchemas));

        auto memoryChunkReader = CreateChunk(
            InitialRows_,
            writeSchema);

        TestRangeReader(
            InitialRows_,
            memoryChunkReader,
            writeSchema,
            readSchema,
            MinKey(),
            MaxKey(),
            SyncLastCommittedTimestamp,
            /*produceAllVersions*/ false);
    }

    void DoAlterValuesToAny()
    {
        auto writeSchema = New<TTableSchema>(ColumnSchemas_);

        auto readColumnSchemas = ColumnSchemas_;
        readColumnSchemas[6].SetSimpleLogicalType(ESimpleLogicalValueType::Any); // Column "v2".
        readColumnSchemas[7].SetSimpleLogicalType(ESimpleLogicalValueType::Any); // Column "v3".
        readColumnSchemas[8].SetSimpleLogicalType(ESimpleLogicalValueType::Any); // Column "v4".
        readColumnSchemas[9].SetSimpleLogicalType(ESimpleLogicalValueType::Any); // Column "v5".
        readColumnSchemas[10].SetSimpleLogicalType(ESimpleLogicalValueType::Any); // Column "v6".
        auto readSchema = New<TTableSchema>(std::move(readColumnSchemas));

        auto memoryChunkReader = CreateChunk(
            InitialRows_,
            writeSchema);

        TestRangeReader(
            InitialRows_,
            memoryChunkReader,
            writeSchema,
            readSchema,
            MinKey(),
            MaxKey(),
            SyncLastCommittedTimestamp,
            /*produceAllVersions*/ false);
    }

    void DoSingleGroup()
    {
        auto writeColumnSchemas = ColumnSchemas_;
        for (auto& column : writeColumnSchemas) {
            column.SetGroup(std::string("G"));
        }
        auto writeSchema = New<TTableSchema>(writeColumnSchemas);

        auto readSchema = New<TTableSchema>(writeColumnSchemas);

        auto memoryChunkReader = CreateChunk(
            InitialRows_,
            writeSchema);

        TestRangeReader(
            InitialRows_,
            memoryChunkReader,
            writeSchema,
            readSchema,
            MinKey(),
            MaxKey(),
            SyncLastCommittedTimestamp,
            /*produceAllVersions*/ false);
    }

    void DoSmallBlocks()
    {
        auto testOptions = GetTestOptions();

        if (testOptions.ChunkFormat == EChunkFormat::TableVersionedIndexed) {
            return;
        }

        auto writeSchema = New<TTableSchema>(ColumnSchemas_);
        auto memoryWriter = New<TMemoryWriter>();

        // Writers do not respect block size limit perfectly, nor are they required to.
        i64 overhead = testOptions.OptimizeFor == EOptimizeFor::Scan
            ? 256_B
            : 1_KB;

        auto config = New<TChunkWriterConfig>();
        config->BlockSize = 1_KB;
        config->EnableSegmentMetaInBlocks = true;
        config->EnableColumnMetaInChunkMeta = false;
        config->Postprocess();

        auto options = New<TChunkWriterOptions>();
        options->OptimizeFor = testOptions.OptimizeFor;
        options->ChunkFormat = testOptions.ChunkFormat;
        options->ConsiderMinRowRangeDataWeight = false;
        options->Postprocess();

        auto chunkWriter = CreateVersionedChunkWriter(
            config,
            options,
            writeSchema,
            memoryWriter,
            /*writeBlocksOptions*/ {});

        Y_UNUSED(chunkWriter->Write(InitialRows_));
        EXPECT_TRUE(WaitForFast(chunkWriter->Close()).IsOK());

        for (const auto& block : memoryWriter->GetBlocks()) {
            EXPECT_LE(block.Size(), config->BlockSize + overhead);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

// Good combination to test all types of segments.
const std::vector<ESimpleLogicalValueType> KeyTypes{
    ESimpleLogicalValueType::Int64,
    // ESimpleLogicalValueType::Int32,
    // ESimpleLogicalValueType::Int16,
    // ESimpleLogicalValueType::Int8,

    ESimpleLogicalValueType::Double,
    ESimpleLogicalValueType::Float,

    ESimpleLogicalValueType::Uint64,
    // ESimpleLogicalValueType::Uint32,
    // ESimpleLogicalValueType::Uint16,
    // ESimpleLogicalValueType::Uint8,

    ESimpleLogicalValueType::String,
    // ESimpleLogicalValueType::Utf8,
    // ESimpleLogicalValueType::Json,
    // ESimpleLogicalValueType::Uuid,

    // ESimpleLogicalValueType::Date,
    // ESimpleLogicalValueType::Datetime,
    // ESimpleLogicalValueType::Timestamp,
    // ESimpleLogicalValueType::Interval,

    ESimpleLogicalValueType::Boolean,
};

////////////////////////////////////////////////////////////////////////////////

class TVersionedChunksHeavyTest
    : public TVersionedChunksHeavyTestBase
    , public testing::WithParamInterface<TTestOptions>
{
private:
    TTestOptions GetTestOptions() override
    {
        return GetParam();
    }
};

TEST_P(TVersionedChunksHeavyTest, FullScanCompaction)
{
    DoFullScanCompaction();
}

TEST_P(TVersionedChunksHeavyTest, TimestampFullScanExtraKeyColumn)
{
    DoTimestampFullScanExtraKeyColumn(50_ts);
}

TEST_P(TVersionedChunksHeavyTest, TimestampFullScanExtraKeyColumnSyncLastCommitted)
{
    DoTimestampFullScanExtraKeyColumn(SyncLastCommittedTimestamp);
}

TEST_P(TVersionedChunksHeavyTest, TimestampFullScanExtraKeyColumnScanSyncLastCommittedNew)
{
    DoTimestampFullScanExtraKeyColumn(SyncLastCommittedTimestamp);
}

TEST_P(TVersionedChunksHeavyTest, GroupsLimitsAndSchemaChange)
{
    DoGroupsLimitsAndSchemaChange();
}

TEST_P(TVersionedChunksHeavyTest, AlterExtraKeyColumns)
{
    DoAlterExtraKeyColumns();
}

TEST_P(TVersionedChunksHeavyTest, AlterExtraValueColumns)
{
    DoAlterExtraValueColumns();
}

TEST_P(TVersionedChunksHeavyTest, AlterValuesToAny)
{
    DoAlterValuesToAny();
}

TEST_P(TVersionedChunksHeavyTest, EmptyReadWideSchemaScan)
{
    DoEmptyReadWideSchema();
}

TEST_P(TVersionedChunksHeavyTest, SingleGroup)
{
    DoSingleGroup();
}

TEST_P(TVersionedChunksHeavyTest, SmallBlocks)
{
    DoSmallBlocks();
}

INSTANTIATE_TEST_SUITE_P(
    TVersionedChunksHeavyTest,
    TVersionedChunksHeavyTest,
    TestOptionsValues,
    [] (const auto& info) {
        return ToString(info.param);
    });

////////////////////////////////////////////////////////////////////////////////

class TVersionedChunksHeavyWithBoundsTest
    : public TVersionedChunksHeavyTestBase
    , public testing::WithParamInterface<std::tuple<
        TTestOptions,
        std::tuple<
            EValueType,
            EValueType
        >
    >>
{
public:
    void DoReadWideSchemaWithBounds()
    {
        auto [lowerBound, upperBound] = GetBounds();

        auto writeSchema = New<TTableSchema>(ColumnSchemas_);

        auto memoryChunkReader = CreateChunk(
            InitialRows_,
            writeSchema);

        auto columnSchemas = ColumnSchemas_;
        auto it = std::find_if(columnSchemas.begin(), columnSchemas.end(), [] (const TColumnSchema& schema) {
            return !schema.SortOrder();
        });
        columnSchemas.insert(it, TColumnSchema("extraKey", EValueType::Boolean).SetSortOrder(ESortOrder::Ascending));
        auto readSchema = New<TTableSchema>(columnSchemas);

        TUnversionedOwningRowBuilder lowerKeyBuilder;
        for (const auto& value : InitialRows_[1].Keys()) {
            lowerKeyBuilder.AddValue(value);
        }
        lowerKeyBuilder.AddValue(lowerBound);
        auto lowerKey = lowerKeyBuilder.FinishRow();

        TUnversionedOwningRowBuilder upperKeyBuilder;
        for (const auto& value : InitialRows_[1].Keys()) {
            upperKeyBuilder.AddValue(value);
        }
        upperKeyBuilder.AddValue(upperBound);
        auto upperKey = upperKeyBuilder.FinishRow();

        TestRangeReader(
            InitialRows_,
            memoryChunkReader,
            writeSchema,
            readSchema,
            lowerKey,
            upperKey,
            25_ts,
            /*produceAllVersions*/ false);
    }

private:
    std::tuple<TUnversionedValue, TUnversionedValue> GetBounds()
    {
        auto [lowerSentinel, upperSentinel] = std::get<1>(GetParam());
        return {MakeUnversionedSentinelValue(lowerSentinel), MakeUnversionedSentinelValue(upperSentinel)};
    }

    TTestOptions GetTestOptions() override
    {
        return std::get<0>(GetParam());
    }
};

TEST_P(TVersionedChunksHeavyWithBoundsTest, ReadWideSchemaWithNonscalarBounds)
{
    DoReadWideSchemaWithBounds();
}

INSTANTIATE_TEST_SUITE_P(
    TVersionedChunksHeavyWithBoundsTest,
    TVersionedChunksHeavyWithBoundsTest,
    ::testing::Combine(
        TestOptionsValues,
        ::testing::Values(
            std::pair(EValueType::Min, EValueType::Min),
            std::pair(EValueType::Min, EValueType::Null),
            std::pair(EValueType::Min, EValueType::Max),
            std::pair(EValueType::Null, EValueType::Null),
            std::pair(EValueType::Null, EValueType::Max),
            std::pair(EValueType::Max, EValueType::Max))),
    [] (const auto& info) {
        return Format("%v_%v_%v",
            std::get<0>(info.param),
            std::get<0>(std::get<1>(info.param)), std::get<1>(std::get<1>(info.param)));
    });

////////////////////////////////////////////////////////////////////////////////

class TVersionedChunksStressTest
    : public TVersionedChunksHeavyTestBase
    , public testing::WithParamInterface<std::tuple<
        TTestOptions,
        /*AreColumnGroupsEnabled*/ bool
    >>
{
protected:
    TTableSchemaPtr WriteSchema_;
    TTableSchemaPtr ReadSchema_;

    bool AreColumnGroupsEnabled()
    {
        return std::get<1>(GetParam());
    }

    TTestOptions GetTestOptions() override
    {
        return std::get<0>(GetParam());
    }

    void ProduceSchemas()
    {
        auto keyColumnCount = std::ssize(KeyTypes);
        std::vector<TColumnSchema> writeSchemaColumns;

        // Keys
        for (int index = 0; index < keyColumnCount; ++index) {
            writeSchemaColumns.push_back(TColumnSchema(Format("k%v", index), KeyTypes[index])
                .SetSortOrder(ESortOrder::Ascending));
        }

        // Values
        writeSchemaColumns.push_back(TColumnSchema("v01", ESimpleLogicalValueType::Int64).SetAggregate(std::string("min")));
        writeSchemaColumns.push_back(TColumnSchema("v02", ESimpleLogicalValueType::Int64));
        writeSchemaColumns.push_back(TColumnSchema("v03", ESimpleLogicalValueType::Uint64));
        writeSchemaColumns.push_back(TColumnSchema("v04", ESimpleLogicalValueType::String));
        writeSchemaColumns.push_back(TColumnSchema("v05", ESimpleLogicalValueType::Double));
        writeSchemaColumns.push_back(TColumnSchema("v06", ESimpleLogicalValueType::Boolean));
        writeSchemaColumns.push_back(TColumnSchema("v07", ESimpleLogicalValueType::Any));
        writeSchemaColumns.push_back(TColumnSchema("v08", ESimpleLogicalValueType::Float));
        // TODO(babenko): uncomment once these types are fully supported by all readers/writers
        // writeSchemaColumns.push_back(TColumnSchema("v09", ESimpleLogicalValueType::Int8));
        // writeSchemaColumns.push_back(TColumnSchema("v10", ESimpleLogicalValueType::Int16));
        // writeSchemaColumns.push_back(TColumnSchema("v11", ESimpleLogicalValueType::Int32));
        // writeSchemaColumns.push_back(TColumnSchema("v12", ESimpleLogicalValueType::Uint8));
        // writeSchemaColumns.push_back(TColumnSchema("v13", ESimpleLogicalValueType::Uint16));
        // writeSchemaColumns.push_back(TColumnSchema("v14", ESimpleLogicalValueType::Uint32));
        // writeSchemaColumns.push_back(TColumnSchema("v15", ESimpleLogicalValueType::Utf8));
        // writeSchemaColumns.push_back(TColumnSchema("v16", ESimpleLogicalValueType::Date));
        // writeSchemaColumns.push_back(TColumnSchema("v17", ESimpleLogicalValueType::Datetime));
        // writeSchemaColumns.push_back(TColumnSchema("v18", ESimpleLogicalValueType::Timestamp));
        // writeSchemaColumns.push_back(TColumnSchema("v19", ESimpleLogicalValueType::Interval));
        // writeSchemaColumns.push_back(TColumnSchema("v20", ESimpleLogicalValueType::Json));
        // writeSchemaColumns.push_back(TColumnSchema("v21", ESimpleLogicalValueType::Uuid));
        // TODO(babenko): test Void type

        if (AreColumnGroupsEnabled()) {
            writeSchemaColumns[2].SetGroup("a");
            writeSchemaColumns[4].SetGroup("a");
            writeSchemaColumns[5].SetGroup("b");
        }

        auto readSchemaColumns = writeSchemaColumns;
        readSchemaColumns.insert(
            readSchemaColumns.begin() + keyColumnCount,
            TColumnSchema(Format("k%v", keyColumnCount), EValueType::Int64)
                .SetSortOrder(ESortOrder::Ascending));

        readSchemaColumns.push_back(TColumnSchema("x1", EValueType::Double));
        readSchemaColumns.push_back(TColumnSchema("x2", EValueType::Uint64));
        std::swap(readSchemaColumns[keyColumnCount + 1], readSchemaColumns[keyColumnCount + 5]);
        std::swap(readSchemaColumns[keyColumnCount + 2], readSchemaColumns[keyColumnCount + 8]);

        WriteSchema_ = New<TTableSchema>(writeSchemaColumns);
        ReadSchema_ = New<TTableSchema>(readSchemaColumns);
    }

    void DoStressTest()
    {
        ProduceSchemas();

        int distinctValueCount = 6;
        for (i64 valueDomainSize : {10, 100, 100000000}) {
            // Generate random values for each type.
            TRandomValueGenerator valueGenerator{Rng_, RowBuffer_, valueDomainSize};
            TRandomKeyGenerator keyGenerator(&valueGenerator, distinctValueCount);
            auto rows = GenerateRandomRows(&valueGenerator, &keyGenerator);

            auto memoryChunkReader = CreateChunk(rows, WriteSchema_);

            for (auto readSchema : {WriteSchema_, ReadSchema_}) {
                auto lookupHashTable = BuildLookupHashTable(memoryChunkReader, readSchema);

                for (auto generateColumnFilter : {false, true}) {
                    for (auto timestamp : {50_ts, AllCommittedTimestamp}) {
                        if (generateColumnFilter && timestamp == AllCommittedTimestamp) {
                            continue;
                        }

                        StressTestLookup(
                            memoryChunkReader,
                            lookupHashTable,
                            timestamp,
                            &keyGenerator,
                            readSchema,
                            rows,
                            generateColumnFilter);

                        if (GetTestOptions().UseIndexedReaderForLookup) {
                            continue;
                        }

                        StressTestRangesWithCommonPrefix(
                            memoryChunkReader,
                            timestamp,
                            &keyGenerator,
                            readSchema,
                            rows,
                            generateColumnFilter);

                        StressTestArbitraryRanges(
                            memoryChunkReader,
                            timestamp,
                            &keyGenerator,
                            &valueGenerator,
                            readSchema,
                            rows,
                            generateColumnFilter);
                    }
                }
            }

            RowBuffer_->Clear();
        }
    }

private:
    static TUnversionedValue MakeUnversionedValue(
        TUnversionedValue value,
        ui16 id)
    {
        value.Id = id;
        return value;
    }

    static TVersionedValue MakeVersionedValue(
        TUnversionedValue value,
        TTimestamp timestamp,
        ui16 id,
        EValueFlags flags = EValueFlags::None)
    {
        TVersionedValue result;
        static_cast<TUnversionedValue&>(result) = value;
        result.Timestamp = timestamp;
        result.Id = id;
        result.Flags = flags;
        return result;
    }

    static std::vector<TUnversionedValue> GenerateRandomValues(
        ESimpleLogicalValueType type,
        TRandomValueGenerator* valueGenerator,
        int distinctValueCount)
    {
        std::vector<TUnversionedValue> values;
        values.reserve(distinctValueCount + 1);

        values.push_back(MakeUnversionedSentinelValue(EValueType::Null));
        for (int index = 0; index < distinctValueCount; ++index) {
            values.push_back(valueGenerator->GetRandomValue(type));
        }

        SortUnique(values);

        return values;
    }

    struct TRandomKeyGenerator
    {
        TRandomKeyGenerator(
            TRandomValueGenerator* valueGenerator,
            int distinctValueCount)
        {
            for (auto keyType : KeyTypes) {
                GetValues(keyType) = GenerateRandomValues(keyType, valueGenerator, distinctValueCount);
            }
        }

        int GetDistinctKeyCount()
        {
            int result = 1;
            for (auto type : KeyTypes) {
                result *= std::ssize(GetValues(type));
            }
            return result;
        }

        std::vector<TUnversionedValue>& GetValues(ESimpleLogicalValueType type)
        {
            switch (type) {
                    case ESimpleLogicalValueType::Int64:
                        return Int64Values_;
                    // case ESimpleLogicalValueType::Int32:
                    //     return Int32Values_;
                    // case ESimpleLogicalValueType::Int16:
                    //     return Int16Values_;
                    // case ESimpleLogicalValueType::Int8:
                    //     return Int8Values_;

                    case ESimpleLogicalValueType::Double:
                        return DoubleValues_;
                    case ESimpleLogicalValueType::Float:
                        return FloatValues_;

                    case ESimpleLogicalValueType::Uint64:
                        return Uint64Values_;
                    // case ESimpleLogicalValueType::Uint32:
                    //     return Uint32Values_;
                    // case ESimpleLogicalValueType::Uint16:
                    //     return Uint16Values_;
                    // case ESimpleLogicalValueType::Uint8:
                    //     return Uint8Values_;

                    case ESimpleLogicalValueType::String:
                        return StringValues_;
                    // case ESimpleLogicalValueType::Utf8:
                    //     return Utf8Values_;
                    // case ESimpleLogicalValueType::Json:
                    //     return JsonValues_;
                    // case ESimpleLogicalValueType::Uuid:
                    //     return UuidValues_;

                    // case ESimpleLogicalValueType::Date:
                    //     return DateValues_;
                    // case ESimpleLogicalValueType::Datetime:
                    //     return DatetimeValues_;
                    // case ESimpleLogicalValueType::Timestamp:
                    //     return TimestampValues_;
                    // case ESimpleLogicalValueType::Interval:
                    //     return IntervalValues_;

                    case ESimpleLogicalValueType::Boolean:
                        return BooleanValues_;
                default:
                    YT_ABORT();
            }
        }

        std::vector<TUnversionedValue> ValueStack;

        void Generate(TVersionedRowBuilder* builder, size_t index)
        {
            ValueStack.clear();

            for (int id = KeyTypes.size() - 1; id >= 0; --id) {
                const auto& values = GetValues(KeyTypes[id]);

                auto value = values[index % values.size()];
                index /= values.size();
                value.Id = id;

                ValueStack.push_back(value);
            }

            while (!ValueStack.empty()) {
                builder->AddKey(ValueStack.back());
                ValueStack.pop_back();
            }
        }

        void Generate(
            TUnversionedRowBuilder* builder,
            size_t index,
            const TTableSchemaPtr& schema,
            bool padWithNulls)
        {
            ValueStack.clear();

            for (int id = schema->GetKeyColumnCount() - 1; id >= 0; --id) {
                const auto& values = GetValues(schema->Columns()[id].CastToV1Type());

                if (id >= std::ssize(KeyTypes)) {
                    if (padWithNulls) {
                        ValueStack.push_back(MakeUnversionedNullValue(id));
                    } else {
                        ValueStack.push_back(values[index % values.size()]);
                        ValueStack.back().Id = id;
                    }
                    continue;
                }

                auto value = values[index % values.size()];
                index /= values.size();
                value.Id = id;

                ValueStack.push_back(value);
            }

            while (!ValueStack.empty()) {
                builder->AddValue(ValueStack.back());
                ValueStack.pop_back();
            }
        }

        void GenerateBound(
            TUnversionedRowBuilder* builder,
            TRandomValueGenerator* valueGenerator,
            TFastRng64* rng)
        {
            auto prefixSize = rng->Uniform(12);

            if (prefixSize > 8) {
                prefixSize = 5;
            } else if (prefixSize > 4) {
                prefixSize = 4;
            } else if (prefixSize > 2) {
                prefixSize = 3;
            } else if (prefixSize > 1) {
                prefixSize = 2;
            } else if (prefixSize > 0) {
                prefixSize = 1;
            } else {
                prefixSize = 0;
            }

            for (size_t id = 0; id < std::min(prefixSize, KeyTypes.size()); ++id) {
                builder->AddValue(MakeUnversionedValue(valueGenerator->GetRandomNullableValue(KeyTypes[id]), id));
            }

            auto sentinel = rng->Uniform(7);
            if (sentinel == 0) {
                builder->AddValue(MakeUnversionedSentinelValue(EValueType::Min));
            }

            if (sentinel == 1) {
                builder->AddValue(MakeUnversionedSentinelValue(EValueType::Max));
            }
        }

        private:
            std::vector<TUnversionedValue> Int64Values_;
            // std::vector<TUnversionedValue> Int32Values_;
            // std::vector<TUnversionedValue> Int16Values_;
            // std::vector<TUnversionedValue> Int8Values_;

            std::vector<TUnversionedValue> DoubleValues_;
            std::vector<TUnversionedValue> FloatValues_;

            std::vector<TUnversionedValue> Uint64Values_;
            // std::vector<TUnversionedValue> Uint32Values_;
            // std::vector<TUnversionedValue> Uint16Values_;
            // std::vector<TUnversionedValue> Uint8Values_;

            std::vector<TUnversionedValue> StringValues_;
            // std::vector<TUnversionedValue> Utf8Values_;
            // std::vector<TUnversionedValue> JsonValues_;
            // std::vector<TUnversionedValue> UuidValues_;

            // std::vector<TUnversionedValue> DateValues_;
            // std::vector<TUnversionedValue> DatetimeValues_;
            // std::vector<TUnversionedValue> TimestampValues_;
            // std::vector<TUnversionedValue> IntervalValues_;

            std::vector<TUnversionedValue> BooleanValues_;
    };

    // Greater value domain size for direct segment encoding.
    std::vector<TVersionedRow> GenerateRandomRows(
        TRandomValueGenerator* valueGenerator,
        TRandomKeyGenerator* keyGenerator)
    {
        auto distinctKeyCount = keyGenerator->GetDistinctKeyCount();

        auto randomUniqueSequence = GetRandomUniqueSequence(
            Rng_,
            Rng_.Uniform(distinctKeyCount / 7, distinctKeyCount / 3),
            0,
            distinctKeyCount);

        TVersionedRowBuilder builder(RowBuffer_);

        std::vector<TVersionedRow> rows;
        rows.reserve(std::ssize(randomUniqueSequence));

        std::vector<TTimestamp> timestamps{10_ts, 20_ts, 30_ts, 40_ts, 50_ts, 60_ts, 70_ts, 80_ts, 90_ts};

        constexpr int SegmentModeSwitchLimit = 500;
        int rowIndex = 0;

        for (auto index : randomUniqueSequence) {
            // Generate random rows selecting value by index from generated.
            keyGenerator->Generate(&builder, index);

            Shuffle(timestamps.begin(), timestamps.end());
            int deleteTimestampCount = Rng_.Uniform(4);
            std::vector<TTimestamp> deleteTimestamps(timestamps.begin(), timestamps.begin() + deleteTimestampCount);
            for (auto timestamp : deleteTimestamps) {
                builder.AddDeleteTimestamp(timestamp);
            }

            std::vector<TTimestamp> writeTimestamps(
                timestamps.begin() + deleteTimestampCount,
                timestamps.begin() + deleteTimestampCount + 4);

            std::vector<bool> sparseColumns(WriteSchema_->GetColumnCount());
            if (rowIndex % SegmentModeSwitchLimit == 0) {
                for (int id = WriteSchema_->GetKeyColumnCount(); id < WriteSchema_->GetColumnCount(); ++id) {
                    sparseColumns[id] = static_cast<bool>(Rng_.Uniform(2));
                }
            }
            ++rowIndex;

            for (int id = WriteSchema_->GetKeyColumnCount(); id < WriteSchema_->GetColumnCount(); ++id) {
                auto count = [&] {
                    if (sparseColumns[id]) {
                        auto count = static_cast<int>(Rng_.Uniform(12));
                        if (count > 3) {
                            count = 0;
                        }
                        return count;
                    } else {
                        return static_cast<int>(Rng_.Uniform(4));
                    }
                }();
                const auto& columnSchema = WriteSchema_->Columns()[id];
                auto type = columnSchema.CastToV1Type();
                for (int i = 0; i < count; ++i) {
                    builder.AddValue(MakeVersionedValue(
                        valueGenerator->GetRandomValue(type),
                        writeTimestamps[i],
                        id,
                        columnSchema.Aggregate().has_value()
                            ? EValueFlags::Aggregate
                            : EValueFlags::None));
                }
            }

            auto row = builder.FinishRow();

            if (row.GetValueCount() > 0) {
                rows.push_back(row);
            }
        }

        return rows;
    }

    TColumnFilter GenerateColumnFilter(const TTableSchemaPtr& readSchema)
    {
        std::vector<int> indexes;
        for (int columnIndex = 0; columnIndex < readSchema->GetColumnCount(); ++columnIndex) {
            if (Rng_.Uniform(2) == 0) {
                indexes.push_back(columnIndex);
            }
        }
        return TColumnFilter{indexes};
    }

    void StressTestLookup(
        IChunkReaderPtr memoryReader,
        TChunkLookupHashTablePtr lookupHashTable,
        TTimestamp timestamp,
        TRandomKeyGenerator* keyGenerator,
        const TTableSchemaPtr& readSchema,
        const std::vector<TVersionedRow>& rows,
        bool generateColumnFilter)
    {
        if (GetTestOptions().UseIndexedReaderForLookup &&
            GetTestOptions().UseBlockCacheForIndexedReader)
        {
            ResetSystemBlockCache();
        }

        // Test lookup keys.
        for (int keyCount : {1, 2, 3, 10, 101, 2000}) {
            TUnversionedRowBuilder builder;

            auto randomUniqueSequence = GetRandomUniqueSequence(
                Rng_,
                std::min(keyCount, keyGenerator->GetDistinctKeyCount() * 2 / 3),
                0,
                keyGenerator->GetDistinctKeyCount());

            std::vector<TUnversionedRow> lookupKeys;
            for (auto index : randomUniqueSequence) {
                builder.Reset();
                keyGenerator->Generate(&builder, index, readSchema, /*padWithNulls*/ lookupKeys.size() % 2 == 0);
                lookupKeys.push_back(RowBuffer_->CaptureRow(builder.GetRow(), false));
            }

            auto columnFilter = generateColumnFilter
                ? GenerateColumnFilter(readSchema)
                : TColumnFilter();

            TestLookupReader(
                rows,
                memoryReader,
                /*lookupHashTable*/ nullptr,
                WriteSchema_,
                readSchema,
                MakeSharedRange(lookupKeys, RowBuffer_),
                columnFilter,
                timestamp,
                timestamp == AllCommittedTimestamp);

            TestLookupReader(
                rows,
                memoryReader,
                lookupHashTable,
                WriteSchema_,
                readSchema,
                MakeSharedRange(lookupKeys, RowBuffer_),
                columnFilter,
                timestamp,
                timestamp == AllCommittedTimestamp);
        }
    }

    void StressTestRangesWithCommonPrefix(
        IChunkReaderPtr memoryReader,
        TTimestamp timestamp,
        TRandomKeyGenerator* keyGenerator,
        const TTableSchemaPtr& readSchema,
        const std::vector<TVersionedRow>& rows,
        bool generateColumnFilter)
    {
        for (int keyCount : {2, 4, 7, 30, 101, 2000}) {
            TUnversionedRowBuilder builder;

            auto randomUniqueSequence = GetRandomUniqueSequence(
                Rng_,
                std::min(keyCount, keyGenerator->GetDistinctKeyCount() * 2 / 3),
                0,
                keyGenerator->GetDistinctKeyCount());

            std::vector<TUnversionedRow> lookupKeys;
            for (auto index : randomUniqueSequence) {
                builder.Reset();
                keyGenerator->Generate(&builder, index, WriteSchema_, false);

                auto sentinel = Rng_.Uniform(7);
                if (sentinel == 0) {
                    builder.AddValue(MakeUnversionedSentinelValue(EValueType::Min));
                }

                if (sentinel == 1) {
                    builder.AddValue(MakeUnversionedSentinelValue(EValueType::Max));
                }

                lookupKeys.push_back(RowBuffer_->CaptureRow(builder.GetRow(), false));
            }

            std::vector<TRowRange> readRanges;
            for (int rangeIndex = 0; rangeIndex < std::ssize(lookupKeys) / 2; ++rangeIndex) {
                readRanges.push_back(TRowRange(lookupKeys[2 * rangeIndex], lookupKeys[2 * rangeIndex + 1]));
            }

            if (readRanges.empty()) {
                continue;
            }

            auto columnFilter = generateColumnFilter
                ? GenerateColumnFilter(readSchema)
                : TColumnFilter();

            TestRangeReader(
                rows,
                memoryReader,
                WriteSchema_,
                readSchema,
                MakeSharedRange(readRanges, RowBuffer_),
                columnFilter,
                timestamp,
                timestamp == AllCommittedTimestamp);
        }
    }

    void StressTestArbitraryRanges(
        IChunkReaderPtr memoryReader,
        TTimestamp timestamp,
        TRandomKeyGenerator* keyGenerator,
        TRandomValueGenerator* valueGenerator,
        const TTableSchemaPtr& readSchema,
        const std::vector<TVersionedRow>& rows,
        bool generateColumnFilter)
    {
        for (i64 rangeCount : {1, 2, 3, 13, 29, 36, 37, 83, 297}) {
            for (int iteration = 0; iteration < 3; ++iteration) {
                TUnversionedRowBuilder builder;

                std::vector<TUnversionedRow> bounds;
                for (int boundIndex = 0; boundIndex < rangeCount * 2; ++boundIndex) {
                    builder.Reset();
                    keyGenerator->GenerateBound(&builder, valueGenerator, &Rng_);
                    bounds.push_back(RowBuffer_->CaptureRow(builder.GetRow(), false));
                }

                std::sort(bounds.begin(), bounds.end());

                YT_VERIFY(bounds.size() % 2 == 0);

                std::vector<TRowRange> readRanges;
                for (int rangeIndex = 0; rangeIndex < std::ssize(bounds) / 2; ++rangeIndex) {
                    readRanges.push_back(TRowRange(bounds[2 * rangeIndex], bounds[2 * rangeIndex + 1]));
                }

                auto columnFilter = generateColumnFilter
                    ? GenerateColumnFilter(readSchema)
                    : TColumnFilter();

                TestRangeReader(
                    rows,
                    memoryReader,
                    WriteSchema_,
                    readSchema,
                    MakeSharedRange(readRanges, RowBuffer_),
                    columnFilter,
                    timestamp,
                    timestamp == AllCommittedTimestamp);
            }
        }
    }
};

TEST_P(TVersionedChunksStressTest, RunStress)
{
    DoStressTest();
}

const auto StressTestOptionsValues = testing::Values(
    TTestOptions{.OptimizeFor = EOptimizeFor::Scan},
    TTestOptions{.OptimizeFor = EOptimizeFor::Scan, .UseNewReader = true},
    TTestOptions{.OptimizeFor = EOptimizeFor::Scan, .UseNewReader = true, .CacheBased = true},
    TTestOptions{.OptimizeFor = EOptimizeFor::Scan, .UseNewReader = true, .SkipValueBlocksForMissingKeys = true},
    TTestOptions{.OptimizeFor = EOptimizeFor::Scan, .UseNewReader = true, .CompressBlockLastKeys = true},
    TTestOptions{.OptimizeFor = EOptimizeFor::Scan, .UseNewReader = true, .CacheBased = true, .CompressBlockLastKeys = true},
    TTestOptions{.OptimizeFor = EOptimizeFor::Scan, .UseNewReader = true, .SkipValueBlocksForMissingKeys = true, .CompressBlockLastKeys = true},
    TTestOptions{.OptimizeFor = EOptimizeFor::Lookup},
    TTestOptions{.OptimizeFor = EOptimizeFor::Lookup, .CacheBased = true},
#if !defined(_asan_enabled_) && !defined(_msan_enabled_)
    TTestOptions{.OptimizeFor = EOptimizeFor::Lookup, .ChunkFormat = EChunkFormat::TableVersionedIndexed},
    TTestOptions{.OptimizeFor = EOptimizeFor::Lookup, .ChunkFormat = EChunkFormat::TableVersionedIndexed, .UseIndexedReaderForLookup = true},
    TTestOptions{.OptimizeFor = EOptimizeFor::Lookup, .ChunkFormat = EChunkFormat::TableVersionedIndexed, .UseIndexedReaderForLookup = true, .UseBlockCacheForIndexedReader = true},
#endif
    TTestOptions{.OptimizeFor = EOptimizeFor::Lookup, .ChunkFormat = EChunkFormat::TableVersionedSlim});

INSTANTIATE_TEST_SUITE_P(
    TVersionedChunksStressTest,
    TVersionedChunksStressTest,
    ::testing::Combine(
        StressTestOptionsValues,
        ::testing::Bool()),
    [] (const auto& info) {
        return Format("%v%v",
            ToString(std::get<0>(info.param)),
            std::get<1>(info.param) ? "Groups" : "");
    });

// TODO(akozhikhov): More thorough test for aggregate columns.

////////////////////////////////////////////////////////////////////////////////

TEST(TScanFormatWriterTest, MemoryUtilizationSmallBlocks)
{
    constexpr int RowCount = 400'000;
    constexpr int PayloadSize = 7;

    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("k", EValueType::Uint64)
            .SetSortOrder(ESortOrder::Ascending),
        TColumnSchema("h1", EValueType::String),
        TColumnSchema("h2", EValueType::String),
        TColumnSchema("h3", EValueType::String),
        TColumnSchema("h4", EValueType::String),
        TColumnSchema("h5", EValueType::String),
        TColumnSchema("h6", EValueType::String),
    });

    auto config = New<TChunkWriterConfig>();
    config->BlockSize = 32768;
    config->Postprocess();

    auto options = New<TChunkWriterOptions>();
    options->OptimizeFor = EOptimizeFor::Scan;
    options->SingleColumnGroupByDefault = true;
    options->Postprocess();

    auto memoryWriter = New<TMemoryWriter>();

    auto chunkWriter = CreateVersionedChunkWriter(
        config,
        options,
        schema,
        memoryWriter,
        /*writeBlocksOptions*/ {});

    // Resist dictionary compression.
    constexpr TStringBuf Letters("ABCDEFGHIJKLMNOPQRSTUVWXYZ");
    TFastRng64 rng{42};

    TChunkedMemoryPool pool;
    auto generatePayload = [&] {
        auto* buffer = pool.AllocateUnaligned(PayloadSize);
        for (int index = 0; index < PayloadSize; ++index) {
            buffer[index] = Letters[rng.Uniform(Letters.size())];
        }

        return TStringBuf(buffer, PayloadSize);
    };

    auto* tracker = TRefCountedTracker::Get();
    size_t peakStringBufferUsage = 0;

    for (int batchIndex = 0; batchIndex < RowCount / 1000; ++batchIndex) {
        std::vector<TVersionedRow> rows;
        rows.reserve(1000);

        for (int i = 0; i < 1000; ++i) {
            auto row = TMutableVersionedRow::Allocate(&pool, 1, 6, 1, 0);
            row.Keys()[0] = MakeUnversionedUint64Value((batchIndex * 1000 + i) * 13, 0);
            row.Values()[0] = MakeVersionedStringValue(generatePayload(), 1_ts, 1);
            row.Values()[1] = MakeVersionedStringValue(generatePayload(), 1_ts, 2);
            row.Values()[2] = MakeVersionedStringValue(generatePayload(), 1_ts, 3);
            row.Values()[3] = MakeVersionedStringValue(generatePayload(), 1_ts, 4);
            row.Values()[4] = MakeVersionedStringValue(generatePayload(), 1_ts, 5);
            row.Values()[5] = MakeVersionedStringValue(generatePayload(), 1_ts, 6);
            row.WriteTimestamps()[0] = 1_ts;
            rows.push_back(row);
        }

        peakStringBufferUsage = std::max(
            peakStringBufferUsage,
            tracker->GetBytesAlive(GetRefCountedTypeKey<NTableChunkFormat::TStringColumnWriterBufferTag>()));

        if (!chunkWriter->Write(rows)) {
            WaitFor(chunkWriter->GetReadyEvent())
                .ThrowOnError();
        }

        pool.Clear();
    }

    EXPECT_TRUE(WaitFor(chunkWriter->Close()).IsOK());

    EXPECT_LT(peakStringBufferUsage, 512_KB);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTableClient
