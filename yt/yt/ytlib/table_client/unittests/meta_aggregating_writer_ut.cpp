#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/ytlib/chunk_client/chunk_reader.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_options.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_statistics.h>
#include <yt/yt/ytlib/chunk_client/client_block_cache.h>
#include <yt/yt/ytlib/chunk_client/data_slice_descriptor.h>
#include <yt/yt/ytlib/chunk_client/memory_reader.h>
#include <yt/yt/ytlib/chunk_client/memory_writer.h>
#include <yt/yt/ytlib/chunk_client/meta_aggregating_writer.h>
#include <yt/yt/ytlib/chunk_client/deferred_chunk_meta.h>

#include <yt/yt/ytlib/table_client/cached_versioned_chunk_meta.h>
#include <yt/yt/ytlib/table_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/table_client/chunk_state.h>
#include <yt/yt/ytlib/table_client/config.h>
#include <yt/yt/ytlib/table_client/helpers.h>
#include <yt/yt/ytlib/table_client/schemaless_multi_chunk_reader.h>
#include <yt/yt/ytlib/table_client/schemaless_chunk_writer.h>

#include <yt/yt/client/table_client/column_sort_schema.h>
#include <yt/yt/client/table_client/unversioned_row.h>
#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/client/table_client/unittests/helpers/helpers.h>

#include <yt/yt/library/query/engine_api/config.h>
#include <yt/yt/library/query/engine_api/column_evaluator.h>

#include <yt/yt/core/compression/public.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/core/yson/string.h>

namespace NYT::NTableClient {
namespace {

using namespace NChunkClient;
using namespace NConcurrency;
using namespace NYTree;
using namespace NYson;

using NChunkClient::TChunkReaderStatistics;
using NChunkClient::NProto::TChunkSpec;

////////////////////////////////////////////////////////////////////////////////

constexpr int RowCount = 1000;

////////////////////////////////////////////////////////////////////////////////

class TMetaAggregatingWriterTest
    : public ::testing::TestWithParam<std::tuple<EOptimizeFor, TTableSchemaPtr, TLegacyReadRange, TColumnFilter>>
{
protected:
    struct TChunkInfo
    {
        TChunkSpec ChunkSpec;
        TRefCountedChunkMetaPtr ChunkMeta;
        TChunkStatePtr ChunkState;
        TMemoryWriterPtr MemoryWriter;
    };

    TRowBufferPtr RowBuffer_ = New<TRowBuffer>();
    std::vector<TUnversionedRow> Rows_;
    TMetaAggregatingWriterOptionsPtr Options_;
    TChunkWriterConfigPtr ChunkWriterConfig_;
    TMemoryWriterPtr MemoryWriter_;
    TChunkedMemoryPool Pool_;

    static constexpr int InputChunkCount = 3;

    TTableSchemaPtr Schema_;

    void SetUp() override
    {
        RowBuffer_ = New<TRowBuffer>();
        Schema_ = std::get<1>(GetParam());

        Options_ = New<TMetaAggregatingWriterOptions>();
        Options_->TableSchema = Schema_;

        ChunkWriterConfig_ = New<TChunkWriterConfig>();
        ChunkWriterConfig_->BlockSize = 256;
        ChunkWriterConfig_->EnableLargeColumnarStatistics = true;

        PrepareChunks();
    }

    void PrepareChunks()
    {
        auto options = New<TChunkWriterOptions>();
        options->OptimizeFor = std::get<0>(GetParam());
        options->Postprocess();

        std::vector<TChunkInfo> inputChunks;
        i64 key = 0;
        auto descending = Schema_->IsSorted() && Schema_->GetSortColumns()[0].SortOrder == ESortOrder::Descending;

        for (int chunkIndex = 0; chunkIndex < InputChunkCount; ++chunkIndex) {
            auto memoryWriter = New<TMemoryWriter>();

            auto chunkWriter = CreateSchemalessChunkWriter(
                ChunkWriterConfig_,
                options,
                Schema_,
                /*nameTable*/ nullptr,
                memoryWriter,
                /*writeBlocksOptions*/ {},
                /*dataSink*/ std::nullopt);

            TUnversionedRowsBuilder builder;
            for (int i = 0; i < RowCount; ++i) {
                builder.AddRow(
                    key,
                    Format("%v", key),
                    TYsonString(Format("{key=%v;value=%v}", key, key + 10)));
                descending ? --key : ++key;
            }
            auto rows = builder.Build();
            Y_UNUSED(chunkWriter->Write(rows));
            WaitFor(chunkWriter->Close())
                .ThrowOnError();
            for (auto row : rows) {
                Rows_.push_back(RowBuffer_->CaptureRow(row));
            }

            TChunkSpec chunkSpec;
            ToProto(chunkSpec.mutable_chunk_id(), NullChunkId);
            inputChunks.push_back({
                .ChunkSpec = chunkSpec,
                .ChunkMeta = memoryWriter->GetChunkMeta(),
                .ChunkState = New<TChunkState>(TChunkState{
                    .BlockCache = GetNullBlockCache(),
                    .ChunkSpec = chunkSpec,
                }),
                .MemoryWriter = memoryWriter,
            });
        }

        MemoryWriter_ = New<TMemoryWriter>();
        auto writer = CreateMetaAggregatingWriter(
            MemoryWriter_,
            Options_);

        WaitFor(writer->Open())
            .ThrowOnError();

        for (const auto& chunkInfo : inputChunks) {
            auto deferredChunkMeta = New<TDeferredChunkMeta>();
            deferredChunkMeta->CopyFrom(*chunkInfo.ChunkMeta);
            writer->AbsorbMeta(deferredChunkMeta, NullChunkId);
            writer->WriteBlocks(
                IChunkWriter::TWriteBlocksOptions(),
                TWorkloadDescriptor(),
                chunkInfo.MemoryWriter->GetBlocks());
        }

        WaitFor(writer->Close(IChunkWriter::TWriteBlocksOptions()))
            .ThrowOnError();
    }

    ISchemalessChunkReaderPtr CreateReader(const TColumnFilter& columnFilter, const TReadRange& readRange)
    {
        TChunkSpec chunkSpec;
        ToProto(chunkSpec.mutable_chunk_id(), NullChunkId);

        auto chunkState = New<TChunkState>(TChunkState{
            .BlockCache = GetNullBlockCache(),
            .ChunkSpec = chunkSpec,
            .TableSchema = Schema_,
        });

        auto memoryReader = CreateMemoryReader(
            MemoryWriter_->GetChunkMeta(),
            MemoryWriter_->GetBlocks());

        return CreateSchemalessRangeChunkReader(
            CreateColumnEvaluatorCache(New<NQueryClient::TColumnEvaluatorCacheConfig>()),
            chunkState,
            New<TColumnarChunkMeta>(*MemoryWriter_->GetChunkMeta()),
            TChunkReaderConfig::GetDefault(),
            TChunkReaderOptions::GetDefault(),
            memoryReader,
            TNameTable::FromSchema(*Schema_),
            /*chunkReadOptions*/ {},
            /*sortColumns*/ {},
            /*omittedInaccessibleColumns*/ {},
            columnFilter,
            readRange);
    }

    void CheckColumnarStatistics()
    {
        TColumnarStatistics expectedStatistics;
        expectedStatistics.Update(Rows_);

        auto largeStatisticsExt = FindProtoExtension<NProto::TLargeColumnarStatisticsExt>(MemoryWriter_->GetChunkMeta()->Getextensions());

        TColumnarStatistics writtenStatistics;
        FromProto(
            &writtenStatistics,
            GetProtoExtension<NProto::TColumnarStatisticsExt>(MemoryWriter_->GetChunkMeta()->Getextensions()),
            largeStatisticsExt ? &*largeStatisticsExt : nullptr,
            GetProtoExtension<NYT::NChunkClient::NProto::TMiscExt>(MemoryWriter_->GetChunkMeta()->Getextensions()).row_count());

        EXPECT_EQ(writtenStatistics, expectedStatistics);
    }
};

TEST(TMetaAggregatingMemoryWriterTest, AccumulatedCompressedSizeRounding)
{
    auto schema = New<TTableSchema>(std::vector<TColumnSchema>{
        TColumnSchema("value", EValueType::Int64),
    });
    auto inputSink = New<TMemoryWriter>();
    auto inputOptions = New<TChunkWriterOptions>();
    inputOptions->CompressionCodec = NCompression::ECodec::None;
    auto inputWriter = CreateSchemalessChunkWriter(
        New<TChunkWriterConfig>(),
        inputOptions,
        schema,
        /*nameTable*/ nullptr,
        inputSink,
        /*writeBlocksOptions*/ {},
        /*dataSink*/ std::nullopt);
    TUnversionedRowsBuilder builder;
    builder.AddRow(42);
    EXPECT_TRUE(inputWriter->Write(builder.Build()));
    WaitFor(inputWriter->Close())
        .ThrowOnError();

    auto inputMeta = New<TDeferredChunkMeta>();
    inputMeta->CopyFrom(*inputSink->GetChunkMeta());
    auto misc = GetProtoExtension<NChunkClient::NProto::TMiscExt>(inputMeta->extensions());
    auto diskSpace = inputSink->GetChunkInfo().disk_space();
    ASSERT_GT(diskSpace, 1);
    misc.set_compressed_data_size(diskSpace - 1);
    SetProtoExtension(inputMeta->mutable_extensions(), misc);

    auto outputSink = New<TMemoryWriter>();
    auto options = New<TMetaAggregatingWriterOptions>();
    options->TableSchema = schema;
    options->CompressionCodec = inputOptions->CompressionCodec;
    auto writer = CreateMetaAggregatingWriter(outputSink, options);
    WaitFor(writer->Open())
        .ThrowOnError();
    for (int chunkIndex = 0; chunkIndex < 2; ++chunkIndex) {
        writer->AbsorbMeta(inputMeta, inputSink->GetChunkId());
        EXPECT_TRUE(writer->WriteBlocks(
            /*options*/ {},
            /*workloadDescriptor*/ {},
            inputSink->GetBlocks()));
    }
    WaitFor(writer->Close(/*options*/ {}))
        .ThrowOnError();

    const auto& statistics = outputSink->GetDataStatistics();
    EXPECT_EQ(2, statistics.row_count());
    EXPECT_EQ(2 * (diskSpace - 1), statistics.compressed_data_size());
    EXPECT_EQ(2 * diskSpace, statistics.regular_disk_space());
}

class TMetaAggregatingWriterBlockSizeTest
    : public ::testing::TestWithParam<std::tuple<EOptimizeFor, bool>>
{ };

TEST_P(TMetaAggregatingWriterBlockSizeTest, UncompressedBlockSize)
{
    auto [optimizeFor, writeBlocks] = GetParam();
    auto schema = New<TTableSchema>(std::vector<TColumnSchema>{
        TColumnSchema("value", EValueType::String),
    });
    auto inputOptions = New<TChunkWriterOptions>();
    inputOptions->OptimizeFor = optimizeFor;
    inputOptions->CompressionCodec = NCompression::ECodec::Lz4;
    inputOptions->Postprocess();

    auto outputSink = New<TMemoryWriter>();
    auto options = New<TMetaAggregatingWriterOptions>();
    options->TableSchema = schema;
    options->CompressionCodec = inputOptions->CompressionCodec;
    auto writer = CreateMetaAggregatingWriter(outputSink, options);
    WaitFor(writer->Open())
        .ThrowOnError();

    i64 expectedMaxBlockSize = 0;
    for (auto valueSize : {8192, 16384, 4096}) {
        auto inputSink = New<TMemoryWriter>();
        auto inputWriter = CreateSchemalessChunkWriter(
            New<TChunkWriterConfig>(),
            inputOptions,
            schema,
            /*nameTable*/ nullptr,
            inputSink,
            /*writeBlocksOptions*/ {},
            /*dataSink*/ std::nullopt);
        TUnversionedRowsBuilder builder;
        builder.AddRow(std::string(valueSize, 'a'));
        Y_UNUSED(inputWriter->Write(builder.Build()));
        WaitFor(inputWriter->Close())
            .ThrowOnError();

        auto inputMeta = New<TDeferredChunkMeta>();
        inputMeta->CopyFrom(*inputSink->GetChunkMeta());
        auto miscExt = GetProtoExtension<NChunkClient::NProto::TMiscExt>(inputMeta->extensions());
        auto blockMetaExt = GetProtoExtension<NProto::TDataBlockMetaExt>(inputMeta->extensions());
        i64 maxUncompressedBlockSize = 0;
        for (const auto& block : blockMetaExt.data_blocks()) {
            maxUncompressedBlockSize = std::max<i64>(maxUncompressedBlockSize, block.uncompressed_size());
        }
        ASSERT_EQ(maxUncompressedBlockSize, miscExt.max_data_block_size());
        for (const auto& block : inputSink->GetBlocks()) {
            ASSERT_LT(block.Size(), maxUncompressedBlockSize);
        }
        expectedMaxBlockSize = std::max(expectedMaxBlockSize, maxUncompressedBlockSize);

        writer->AbsorbMeta(inputMeta, inputSink->GetChunkId());
        if (writeBlocks) {
            EXPECT_TRUE(writer->WriteBlocks(/*options*/ {}, /*workloadDescriptor*/ {}, inputSink->GetBlocks()));
        } else {
            for (const auto& block : inputSink->GetBlocks()) {
                EXPECT_TRUE(writer->WriteBlock(/*options*/ {}, /*workloadDescriptor*/ {}, block));
            }
        }
    }

    WaitFor(writer->Close(/*options*/ {}))
        .ThrowOnError();
    auto miscExt = GetProtoExtension<NChunkClient::NProto::TMiscExt>(outputSink->GetChunkMeta()->extensions());
    EXPECT_EQ(expectedMaxBlockSize, miscExt.max_data_block_size());
}

INSTANTIATE_TEST_SUITE_P(Test,
    TMetaAggregatingWriterBlockSizeTest,
    ::testing::Combine(
        ::testing::Values(EOptimizeFor::Scan, EOptimizeFor::Lookup),
        ::testing::Bool()));

TEST_P(TMetaAggregatingWriterTest, ReadAll)
{
    auto reader = CreateReader(/*columnFilter*/ {}, /*readRange*/ {});
    CheckSchemalessResult(Rows_, reader, Schema_->GetKeyColumnCount());
    CheckColumnarStatistics();
}

TEST_P(TMetaAggregatingWriterTest, Range)
{
    const auto& readRange = std::get<2>(GetParam());
    const auto& columnFilter = std::get<3>(GetParam());
    auto keyColumnCount = Schema_->GetKeyColumnCount();
    auto nameTable = TNameTable::FromSchema(*Schema_);
    auto expected = CreateFilteredRangedRows(
        Rows_,
        nameTable,
        nameTable,
        columnFilter,
        readRange,
        &Pool_,
        keyColumnCount);

    auto lowerReadLimit = ReadLimitFromLegacyReadLimit(readRange.LowerLimit(), /*isUpper*/ false, keyColumnCount);
    auto upperReadLimit = ReadLimitFromLegacyReadLimit(readRange.UpperLimit(), /*isUpper*/ true, keyColumnCount);
    auto reader = CreateReader(columnFilter, TReadRange(lowerReadLimit, upperReadLimit));
    CheckSchemalessResult(expected, reader, keyColumnCount);
    CheckColumnarStatistics();
}

INSTANTIATE_TEST_SUITE_P(Test,
    TMetaAggregatingWriterTest,
    ::testing::Combine(
        ::testing::Values(
            EOptimizeFor::Scan,
            EOptimizeFor::Lookup),
        ::testing::Values(
            ConvertTo<TTableSchemaPtr>(TYsonString(TStringBuf(
                "<strict=%true>["
                "{name = c0; type = int64};"
                "{name = c1; type = string};"
                "{name = c2; type = any};"
            "]"))),
            ConvertTo<TTableSchemaPtr>(TYsonString(TStringBuf(
                "<strict=%true>["
                "{name = c0; type = int64; sort_order = ascending};"
                "{name = c1; type = string};"
                "{name = c2; type = any};"
            "]"))),
            ConvertTo<TTableSchemaPtr>(TYsonString(TStringBuf(
                "<strict=%true>["
                "{name = c0; type = int64; sort_order = descending};"
                "{name = c1; type = string};"
                "{name = c2; type = any};"
            "]")))),
        ::testing::Values(
            TLegacyReadRange(TLegacyReadLimit().SetRowIndex(0), TLegacyReadLimit().SetRowIndex(1)),
            TLegacyReadRange(TLegacyReadLimit().SetRowIndex(17), TLegacyReadLimit().SetRowIndex(30)),
            TLegacyReadRange(TLegacyReadLimit().SetRowIndex(RowCount - 9), TLegacyReadLimit().SetRowIndex(RowCount))),
        ::testing::Values(TColumnFilter(), TColumnFilter({0}), TColumnFilter({0, 2}))
));

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTableClient
