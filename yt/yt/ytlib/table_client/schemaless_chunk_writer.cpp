#include "schemaless_chunk_writer.h"

#include "chunk_meta_extensions.h"
#include "config.h"
#include "helpers.h"
#include "hunks.h"
#include "partitioner.h"
#include "rows_digest.h"
#include "schemaless_block_writer.h"
#include "skynet_column_evaluator.h"
#include "table_ypath_proxy.h"
#include "versioned_chunk_writer.h"

#include <yt/yt/ytlib/table_chunk_format/column_writer.h>
#include <yt/yt/ytlib/table_chunk_format/data_block_writer.h>
#include <yt/yt/ytlib/table_chunk_format/schemaless_column_writer.h>

#include <yt/yt/ytlib/chunk_client/block_cache.h>
#include <yt/yt/ytlib/chunk_client/chunk_writer.h>
#include <yt/yt/ytlib/chunk_client/deferred_chunk_meta.h>
#include <yt/yt/ytlib/chunk_client/dispatcher.h>
#include <yt/yt/ytlib/chunk_client/encoding_chunk_writer.h>
#include <yt/yt/ytlib/chunk_client/helpers.h>
#include <yt/yt/ytlib/chunk_client/multi_chunk_writer_base.h>

#include <yt/yt/ytlib/cypress_client/cypress_ypath_proxy.h>
#include <yt/yt/ytlib/cypress_client/rpc_helpers.h>

#include <yt/yt/ytlib/object_client/helpers.h>
#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/ytlib/transaction_client/transaction_listener.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/config.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/library/query/engine_api/column_evaluator.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/transaction_client/timestamp_provider.h>

#include <yt/yt/client/signature/generator.h>
#include <yt/yt/client/signature/signature.h>

#include <yt/yt/client/table_client/check_schema_compatibility.h>
#include <yt/yt/client/table_client/columnar_data_weight.h>
#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_batch.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/table_upload_options.h>
#include <yt/yt/client/table_client/timestamped_schema_helpers.h>

#include <yt/yt/client/api/distributed_table_session.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/core/misc/random.h>

#include <util/generic/cast.h>
#include <util/generic/ylimits.h>

#include <array>
#include <utility>

namespace NYT::NTableClient {

using namespace NApi;
using namespace NChunkClient::NProto;
using namespace NChunkClient;
using namespace NConcurrency;
using namespace NCrypto;
using namespace NCypressClient;
using namespace NNodeTrackerClient;
using namespace NObjectClient;
using namespace NQueryClient;
using namespace NRpc;
using namespace NTableChunkFormat;
using namespace NTableClient::NProto;
using namespace NTabletClient;
using namespace NTracing;
using namespace NTransactionClient;
using namespace NYPath;
using namespace NYTree;
using namespace NYson;

using NYT::FromProto;
using NYT::ToProto;
using NYT::TRange;

static const i64 PartitionRowCountThreshold = 1000 * 1000;
static const i64 PartitionRowCountLimit = std::numeric_limits<i32>::max() - PartitionRowCountThreshold;
static const i64 MinRowRangeDataWeight = 64_KB;

////////////////////////////////////////////////////////////////////////////////

TChunkTimestamps::TChunkTimestamps(TTimestamp minTimestamp, TTimestamp maxTimestamp)
    : MinTimestamp(minTimestamp)
    , MaxTimestamp(maxTimestamp)
{ }

////////////////////////////////////////////////////////////////////////////////

void ValidateRowWeight(i64 weight, const TChunkWriterConfigPtr& config, const TChunkWriterOptionsPtr& options)
{
    if (!options->ValidateRowWeight || weight < config->MaxRowWeight) {
        return;
    }

    THROW_ERROR_EXCEPTION(NTableClient::EErrorCode::RowWeightLimitExceeded,
        "Row weight is too large")
        .With("row_weight", weight)
        .With("row_weight_limit", config->MaxRowWeight);
}

void ValidateKeyWeight(i64 weight, const TChunkWriterConfigPtr& config, const TChunkWriterOptionsPtr& options)
{
    if (!options->ValidateKeyWeight || weight < config->MaxKeyWeight) {
        return;
    }

    THROW_ERROR_EXCEPTION(NTableClient::EErrorCode::RowWeightLimitExceeded,
        "Key weight is too large")
        .With("key_weight", weight)
        .With("key_weight_limit", config->MaxKeyWeight);
}

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

void ValidateColumnarWriteSchema(
    const TTableSchemaPtr& schema,
    const TChunkWriterOptionsPtr& options)
{
    if (!schema->IsStrict() || schema->HasComputedColumns() ||
        schema->HasHunkColumns() || options->EnableSkynetSharing ||
        options->SchemaModification != ETableSchemaModification::None ||
        options->VersionedWriteOptions.WriteMode != EVersionedIOMode::Default ||
        options->GetEffectiveChunkFormat(/*versioned*/ false) != EChunkFormat::TableUnversionedColumnar)
    {
        THROW_ERROR_EXCEPTION("Unsupported schema or mode for columnar writes");
    }
}

////////////////////////////////////////////////////////////////////////////////

TUnversionedOwningRow MaterializeRow(
    TRange<const IUnversionedColumnarRowBatch::TColumn*> columns,
    int rowIndex)
{
    TUnversionedOwningRowBuilder builder;
    for (const auto* column : columns) {
        builder.AddValue(ReadColumnarValue(*column, rowIndex));
    }

    return builder.FinishRow();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TUnversionedChunkWriterBase
    : public ISchemalessChunkWriter
{
public:
    TUnversionedChunkWriterBase(
        TChunkWriterConfigPtr config,
        TChunkWriterOptionsPtr options,
        IChunkWriterPtr chunkWriter,
        IChunkWriter::TWriteBlocksOptions writeBlocksOptions,
        IBlockCachePtr blockCache,
        TTableSchemaPtr schema,
        TNameTablePtr nameTable,
        const TChunkTimestamps& chunkTimestamps,
        const std::optional<NChunkClient::TDataSink>& dataSink)
        : Logger(TableClientLogger().WithTag("ChunkWriterId", TGuid::Create()))
        , Schema_(std::move(schema))
        , ChunkTimestamps_(chunkTimestamps)
        , ChunkNameTable_(nameTable ? std::move(nameTable) : TNameTable::FromSchemaStable(*Schema_))
        , Config_(std::move(config))
        , Options_(std::move(options))
        , BlockSize_(GetWriteBlockSize(Config_, Options_))
        , BufferSize_(GetWriteBufferSize(Config_, Options_))
        , TraceContext_(CreateTraceContextFromCurrent("ChunkWriter"))
        , FinishGuard_(TraceContext_)
        , RandomGenerator_(RandomNumber<ui64>())
        , SamplingThreshold_(static_cast<ui64>(MaxFloor<ui64>() * Config_->SampleRate))
        , TruncatedSampleValueBuffer_(New<TRowBuffer>(
            TDefaultRowBufferPoolTag(),
            TChunkedMemoryPool::DefaultStartChunkSize,
            Options_->MemoryUsageTracker,
            /*allowMemoryOvercommit*/ true))
        , ColumnarStatistics_(TColumnarStatistics::MakeEmpty(ChunkNameTable_->GetSize(), Options_->EnableColumnarValueStatistics, Config_->EnableLargeColumnarStatistics))
    {
        YT_VERIFY(BlockSize_ > 0);
        YT_VERIFY(BufferSize_ > 0);

        if (dataSink) {
            PackBaggageForChunkWriter(
                TraceContext_,
                *dataSink,
                TExtraChunkTags{
                    .CompressionCodec = Options_->CompressionCodec,
                    .ErasureCodec = chunkWriter->GetErasureCodecId(),
                });
        }

        // NB(gepardo). TEncodingChunkWriter writes the blocks into the underlying writer in a callback.
        // We need the callback to capture the baggage, so we create EncodingChunkWriter_ here under trace
        // context, not in the initialization list above.
        TCurrentTraceContextGuard traceGuard(TraceContext_);
        EncodingChunkWriter_ = New<TEncodingChunkWriter>(
            Config_,
            Options_,
            std::move(chunkWriter),
            std::move(writeBlocksOptions),
            std::move(blockCache),
            Logger);
    }

    TFuture<void> Close() override
    {
        TCurrentTraceContextGuard traceGuard(TraceContext_);

        if (RowCount_.load(std::memory_order::relaxed) == 0) {
            // Empty chunk.
            return OKFuture;
        }

        return BIND(&TUnversionedChunkWriterBase::DoClose, MakeStrong(this))
            .AsyncVia(TDispatcher::Get()->GetWriterInvoker())
            .Run();
    }

    TFuture<void> GetReadyEvent() override
    {
        return EncodingChunkWriter_->GetReadyEvent();
    }

    i64 GetMetaSize() const override
    {
        // Other meta parts are negligible.
        return BlockMetaExtSize_ + SamplesExtSize_ + ChunkNameTable_->GetByteSize();
    }

    i64 GetCompressedDataSize() const override
    {
        return EncodingChunkWriter_->GetDataStatistics().compressed_data_size();
    }

    bool IsCloseDemanded() const override
    {
        return EncodingChunkWriter_->IsCloseDemanded();
    }

    TDeferredChunkMetaPtr GetMeta() const override
    {
        return EncodingChunkWriter_->GetMeta();
    }

    TChunkId GetChunkId() const override
    {
        return EncodingChunkWriter_->GetChunkId();
    }

    TDataStatistics GetDataStatistics() const override
    {
        auto dataStatistics = EncodingChunkWriter_->GetDataStatistics();
        dataStatistics.set_row_count(RowCount_.load(std::memory_order::relaxed));
        return dataStatistics;
    }

    TCodecStatistics GetCompressionStatistics() const override
    {
        return EncodingChunkWriter_->GetCompressionStatistics();
    }

    const TNameTablePtr& GetNameTable() const override
    {
        return ChunkNameTable_;
    }

    const TTableSchemaPtr& GetSchema() const override
    {
        return Schema_;
    }

    i64 GetDataWeight() const override
    {
        return DataWeight_.load(std::memory_order::relaxed);
    }

    std::optional<TRowsDigest> GetDigest() const override
    {
        return std::nullopt;
    }

protected:
    const NLogging::TLogger Logger;

    const TTableSchemaPtr Schema_;
    const TChunkTimestamps ChunkTimestamps_;

    TNameTablePtr ChunkNameTable_;

    const TChunkWriterConfigPtr Config_;
    const TChunkWriterOptionsPtr Options_;

    const i64 BlockSize_;
    const i64 BufferSize_;

    std::atomic<i64> RowCount_ = 0;
    std::atomic<i64> DataWeight_ = 0;
    i64 DataWeightSinceLastBlockFlush_ = 0;

    TEncodingChunkWriterPtr EncodingChunkWriter_;
    TLegacyOwningKey LastKey_;

    NProto::TDataBlockMetaExt BlockMetaExt_;

    const TTraceContextPtr TraceContext_;
    const TTraceContextFinishGuard FinishGuard_;

    virtual EChunkFormat GetChunkFormat() const = 0;
    virtual bool SupportBoundaryKeys() const = 0;

    bool IsSorted() const
    {
        return Schema_->IsSorted() && SupportBoundaryKeys();
    }

    void RegisterBlock(TBlock& block, TUnversionedRow lastRow)
    {
        if (IsSorted()) {
            ToProto(
                block.Meta.mutable_last_key(),
                lastRow.FirstNElements(Schema_->GetKeyColumnCount()));
        }

        YT_VERIFY(block.Meta.uncompressed_size() > 0);

        block.Meta.set_block_index(BlockMetaExt_.data_blocks_size());

        BlockMetaExtSize_ += block.Meta.ByteSizeLong();
        BlockMetaExt_.add_data_blocks()->Swap(&block.Meta);

        // NB: Currently schemaless writer does not support system blocks.
        EncodingChunkWriter_->WriteBlock(
            std::move(block.Data),
            EBlockType::UncompressedData,
            block.GroupIndex);
    }

    void ProcessRowset(TRange<TUnversionedRow> rows)
    {
        if (rows.Empty()) {
            return;
        }

        EmitRandomSamples(rows);

        if (IsSorted()) {
            CaptureBoundaryKeys(rows);
        }

        ColumnarStatistics_.Update(rows);
    }

    TRange<i64> GetOrComputeColumnarRowWeights(
        const IUnversionedColumnarRowBatchPtr& batch,
        TRange<const IUnversionedColumnarRowBatch::TColumn*> columns,
        std::vector<i64>* fallbackWeights)
    {
        auto rowCount = batch->GetRowCount();
        if (rowCount > 0) {
            ValidateKeyWeight(/*weight*/ 1, Config_, Options_);
        }

        if (const auto* weights = batch->FindDataWeights()) {
            if (weights->MaxValueWeight > MaxStringValueLength) {
                IsCompatibleWithDynamicTableConstraints_ = false;
            }
            return weights->RowWeights;
        }

        fallbackWeights->assign(rowCount, 1);
        auto weights = TMutableRange(*fallbackWeights);
        for (const auto* column : columns) {
            i64 maxWeight;
            AccumulateColumnarDataWeights(*column, weights, &maxWeight);
            if (maxWeight > MaxStringValueLength) {
                IsCompatibleWithDynamicTableConstraints_ = false;
            }
        }
        return weights;
    }

    void CaptureColumnarBoundaryKeys(
        TRange<const IUnversionedColumnarRowBatch::TColumn*> columns,
        int startIndex,
        int endIndex)
    {
        if (!IsSorted() || startIndex == endIndex) {
            return;
        }

        auto keyColumns = columns.Slice(0, Schema_->GetKeyColumnCount());
        auto firstKey = MaterializeRow(keyColumns, startIndex);
        auto lastKey = MaterializeRow(keyColumns, endIndex - 1);
        std::array<TUnversionedRow, 2> rows{firstKey, lastKey};
        CaptureBoundaryKeys(rows);
    }

    TColumnarStatisticsAccumulator CreateColumnarStatisticsAccumulator()
    {
        return TColumnarStatisticsAccumulator(&ColumnarStatistics_);
    }

    void EmitColumnarSamples(
        TRange<const IUnversionedColumnarRowBatch::TColumn*> columns,
        int rowCount)
    {
        if (rowCount == 0) {
            return;
        }
        TUnversionedRowBuilder builder(columns.Size());
        auto makeSample = [&] (int rowIndex) -> TUnversionedRow {
            builder.Reset();
            for (const auto* column : columns) {
                builder.AddValue(ReadColumnarValue(*column, rowIndex));
            }
            return builder.GetRow();
        };
        for (int rowIndex = 0; rowIndex < rowCount; ++rowIndex) {
            if (RandomGenerator_.Generate<ui64>() < SamplingThreshold_) {
                EmitSample(makeSample(rowIndex));
            }
        }
        if (SamplesExtSize_ == 0 && !Sample_) {
            Sample_ = TUnversionedOwningRow(makeSample(0));
        }
        if (SamplesExtSize_ > 0 && Sample_) {
            Sample_ = TUnversionedOwningRow();
        }
    }

    virtual void PrepareChunkMeta()
    {
        auto& miscExt = EncodingChunkWriter_->MiscExt();
        miscExt.set_sorted(IsSorted());
        miscExt.set_unique_keys(Schema_->IsUniqueKeys());
        miscExt.set_row_count(RowCount_.load(std::memory_order::relaxed));
        miscExt.set_data_weight(DataWeight_.load(std::memory_order::relaxed));
        miscExt.set_is_compatible_with_dynamic_table_constraints(IsCompatibleWithDynamicTableConstraints_);

        if (ChunkTimestamps_.MinTimestamp != NullTimestamp) {
            miscExt.set_min_timestamp(ToProto(ChunkTimestamps_.MinTimestamp));
        }
        if (ChunkTimestamps_.MaxTimestamp != NullTimestamp) {
            miscExt.set_max_timestamp(ToProto(ChunkTimestamps_.MaxTimestamp));
        }

        if (Options_->EnableSkynetSharing) {
            miscExt.set_shared_to_skynet(true);
        }

        auto meta = EncodingChunkWriter_->GetMeta();
        FillCommonMeta(meta.Get());

        auto nameTableExt = ToProto<TNameTableExt>(ChunkNameTable_);
        SetProtoExtension(meta->mutable_extensions(), nameTableExt);

        auto schemaExt = ToProto<TTableSchemaExt>(*Schema_);
        SetProtoExtension(meta->mutable_extensions(), schemaExt);

        meta->RegisterFinalizer([blockMetaExt = std::move(BlockMetaExt_)] (TDeferredChunkMeta* meta) mutable {
            YT_VERIFY(meta->BlockIndexMapping());
            const auto& mapping = *meta->BlockIndexMapping();
            // Note that simply mapping each block's block_index is not enough.
            // Currently, our code assumes that blocks follow in ascending order
            // of block indexes (which is quite natural assumption).
            NProto::TDataBlockMetaExt reorderedBlockMetaExt;
            reorderedBlockMetaExt.mutable_data_blocks()->Reserve(blockMetaExt.data_blocks().size());
            for (ssize_t index = 0; index < blockMetaExt.data_blocks_size(); ++index) {
                reorderedBlockMetaExt.add_data_blocks();
            }
            for (auto& block : *blockMetaExt.mutable_data_blocks()) {
                auto index = block.block_index();
                YT_VERIFY(index < std::ssize(mapping));
                auto mappedIndex = mapping[index];
                reorderedBlockMetaExt.mutable_data_blocks(mappedIndex)->Swap(&block);
                reorderedBlockMetaExt.mutable_data_blocks(mappedIndex)->set_block_index(mappedIndex);
            }
            SetProtoExtension(meta->mutable_extensions(), reorderedBlockMetaExt);
        });

        if (SamplesExtSize_ == 0 && Sample_) {
            EmitSample(Sample_);
        }
        SetProtoExtension(meta->mutable_extensions(), SamplesExt_);

        if (!Options_->EnableColumnarValueStatistics) {
            // Just in case...
            ColumnarStatistics_.ClearValueStatistics();
        }
        if (!Options_->EnableRowCountInColumnarStatistics) {
            ColumnarStatistics_.ChunkRowCount.reset();
        }
        SetProtoExtension(meta->mutable_extensions(), ToProto<TColumnarStatisticsExt>(ColumnarStatistics_));
        if (!ColumnarStatistics_.LargeStatistics.IsEmpty() && Config_->EnableLargeColumnarStatistics) {
            SetProtoExtension(meta->mutable_extensions(), ToProto<TLargeColumnarStatisticsExt>(ColumnarStatistics_.LargeStatistics));
        }

        if (IsSorted()) {
            ToProto(BoundaryKeysExt_.mutable_max(), LastKey_);
            SetProtoExtension(meta->mutable_extensions(), BoundaryKeysExt_);
        }

        if (Options_->MaxHeavyColumns > 0) {
            auto columnCount = GetNameTable()->GetSize();
            auto heavyColumnStatisticsExt = GetHeavyColumnStatisticsExt(
                ColumnarStatistics_,
                [&] (int columnIndex) {
                    return TColumnStableName(std::string{GetNameTable()->GetName(columnIndex)});
                },
                columnCount,
                Options_->MaxHeavyColumns);
            SetProtoExtension(meta->mutable_extensions(), std::move(heavyColumnStatisticsExt));
        }

        if (Schema_->IsSorted()) {
            // Sorted or partition chunks.
            TKeyColumnsExt keyColumnsExt;
            ToProto(keyColumnsExt.mutable_names(), Schema_->GetKeyColumns());
            SetProtoExtension(meta->mutable_extensions(), keyColumnsExt);
        }
    }

    virtual void DoClose()
    {
        PrepareChunkMeta();

        EncodingChunkWriter_->Close();
    }

    i64 UpdateDataWeight(TUnversionedRow row)
    {
        i64 weight = 1;
        int keyColumnCount = IsSorted() ? Schema_->GetKeyColumnCount() : 0;

        for (int index = 0; index < keyColumnCount; ++index) {
            auto valueWeight = NTableClient::GetDataWeight(row[index]);
            if (valueWeight > MaxStringValueLength) {
                IsCompatibleWithDynamicTableConstraints_ = false;
            }
            weight += valueWeight;
        }
        ValidateKeyWeight(weight, Config_, Options_);

        for (int index = keyColumnCount; index < static_cast<int>(row.GetCount()); ++index) {
            const auto& value = row[index];
            auto valueWeight = GetDataWeightWithoutHunkEncoding(value);
            if (valueWeight > MaxStringValueLength) {
                IsCompatibleWithDynamicTableConstraints_ = false;
            }
            weight += valueWeight;
        }
        return UpdateDataWeight(weight);
    }

    i64 UpdateDataWeight(i64 weight)
    {
        ValidateRowWeight(weight, Config_, Options_);

        if (weight > MaxClientVersionedRowDataWeight) {
            IsCompatibleWithDynamicTableConstraints_ = false;
        }

        DataWeight_.fetch_add(weight, std::memory_order::relaxed);
        DataWeightSinceLastBlockFlush_ += weight;

        return weight;
    }

private:
    i64 BlockMetaExtSize_ = 0;

    NProto::TBoundaryKeysExt BoundaryKeysExt_;

    TRandomGenerator RandomGenerator_;
    const ui64 SamplingThreshold_;

    TRowBufferPtr TruncatedSampleValueBuffer_;
    TUnversionedOwningRow Sample_;
    NProto::TSamplesExt SamplesExt_;
    i64 SamplesExtSize_ = 0;

    TColumnarStatistics ColumnarStatistics_;
    bool IsCompatibleWithDynamicTableConstraints_ = true;

    void FillCommonMeta(TChunkMeta* meta) const
    {
        meta->set_type(ToProto(EChunkType::Table));
        meta->set_format(ToProto(GetChunkFormat()));

        {
            auto chunkFeatures = FromProto<EChunkFeatures>(meta->features());

            bool hasDescendingColumns = false;
            for (const auto& column : Schema_->Columns()) {
                if (column.SortOrder() == ESortOrder::Descending) {
                    hasDescendingColumns = true;
                }
            }

            if (hasDescendingColumns) {
                chunkFeatures |= EChunkFeatures::DescendingSortOrder;
            }

            if (Schema_->HasHunkColumns()) {
                chunkFeatures |= EChunkFeatures::UnversionedHunks;
            }

            meta->set_features(ToProto(chunkFeatures));
        }

        if (Config_->TestingOptions->AddUnsupportedFeature) {
            meta->set_features(0xFFFF);
        }
    }

    void EmitRandomSamples(TRange<TUnversionedRow> rows)
    {
        for (auto row : rows) {
            if (RandomGenerator_.Generate<ui64>() < SamplingThreshold_) {
                EmitSample(row);
            }
        }

        if (SamplesExtSize_ == 0 && !Sample_) {
            Sample_ = TUnversionedOwningRow(rows.Front());
        }
        if (SamplesExtSize_ > 0 && Sample_) {
            Sample_ = TUnversionedOwningRow();
        }
    }

    void CaptureBoundaryKeys(TRange<TUnversionedRow> rows)
    {
        if (!BoundaryKeysExt_.has_min()) {
            auto firstRow = rows.Front();
            ToProto(
                BoundaryKeysExt_.mutable_min(),
                firstRow.FirstNElements(Schema_->GetKeyColumnCount()));
        }

        auto lastRow = rows.Back();
        LastKey_ = TLegacyOwningKey(lastRow.FirstNElements(Schema_->GetKeyColumnCount()));
    }

    void EmitSample(TUnversionedRow row)
    {
        auto sampleValues = TruncateUnversionedValues(row.Elements(), TruncatedSampleValueBuffer_, {
            .ClipAfterOverflow = false,
            .UseOriginalDataWeightInSamples = Config_->UseOriginalDataWeightInSamples,
            .MaxTotalSize = MaxSampleSize,
        });

        auto entry = SerializeToString(sampleValues.Values);
        SamplesExt_.add_entries(entry);
        SamplesExt_.add_weights(sampleValues.Size);
        SamplesExtSize_ += entry.length();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TSchemalessChunkWriter
    : public TUnversionedChunkWriterBase
{
public:
    TSchemalessChunkWriter(
        TChunkWriterConfigPtr config,
        TChunkWriterOptionsPtr options,
        IChunkWriterPtr chunkWriter,
        IChunkWriter::TWriteBlocksOptions writeBlocksOptions,
        IBlockCachePtr blockCache,
        TTableSchemaPtr schema,
        TNameTablePtr nameTable,
        const TChunkTimestamps& chunkTimestamps,
        const std::optional<NChunkClient::TDataSink>& dataSink)
        : TUnversionedChunkWriterBase(
            std::move(config),
            std::move(options),
            std::move(chunkWriter),
            std::move(writeBlocksOptions),
            std::move(blockCache),
            std::move(schema),
            std::move(nameTable),
            chunkTimestamps,
            dataSink)
        , BlockWriter_(std::make_unique<THorizontalBlockWriter>(Schema_, Options_->MemoryUsageTracker))
    { }

    i64 GetCompressedDataSize() const override
    {
        return TUnversionedChunkWriterBase::GetCompressedDataSize() +
           (BlockWriter_ ? BlockWriter_->GetBlockSize() : 0);
    }

    bool Write(TRange<TUnversionedRow> rows) override
    {
        TCurrentTraceContextGuard traceGuard(TraceContext_);

        for (auto row : rows) {
            UpdateDataWeight(row);
            i64 rowCount = RowCount_.fetch_add(1, std::memory_order::relaxed) + 1;
            BlockWriter_->WriteRow(row);

            if (BlockWriter_->GetBlockSize() >= BlockSize_ ||
                DataWeightSinceLastBlockFlush_ > Config_->MaxDataWeightBetweenBlocks)
            {
                DataWeightSinceLastBlockFlush_ = 0;
                auto block = BlockWriter_->FlushBlock();
                block.Meta.set_chunk_row_count(rowCount);
                RegisterBlock(block, row);
                BlockWriter_ = std::make_unique<THorizontalBlockWriter>(Schema_, Options_->MemoryUsageTracker);
            }
        }

        ProcessRowset(rows);
        return EncodingChunkWriter_->IsReady();
    }

private:
    std::unique_ptr<THorizontalBlockWriter> BlockWriter_;

    EChunkFormat GetChunkFormat() const override
    {
        return EChunkFormat::TableUnversionedSchemalessHorizontal;
    }

    bool SupportBoundaryKeys() const override
    {
        return true;
    }

    void DoClose() override
    {
        if (BlockWriter_->GetRowCount() > 0) {
            auto block = BlockWriter_->FlushBlock();
            block.Meta.set_chunk_row_count(RowCount_.load(std::memory_order::relaxed));
            RegisterBlock(block, LastKey_.Get());
        }

        TUnversionedChunkWriterBase::DoClose();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TColumnUnversionedChunkWriter
    : public TUnversionedChunkWriterBase
    , public IColumnarUnversionedWriter
{
public:
    TColumnUnversionedChunkWriter(
        TChunkWriterConfigPtr config,
        TChunkWriterOptionsPtr options,
        IChunkWriterPtr chunkWriter,
        IChunkWriter::TWriteBlocksOptions writeBlocksOptions,
        IBlockCachePtr blockCache,
        TTableSchemaPtr schema,
        TNameTablePtr nameTable,
        const TChunkTimestamps& chunkTimestamps,
        const std::optional<NChunkClient::TDataSink>& dataSink)
        : TUnversionedChunkWriterBase(
            std::move(config),
            std::move(options),
            std::move(chunkWriter),
            std::move(writeBlocksOptions),
            std::move(blockCache),
            std::move(schema),
            std::move(nameTable),
            chunkTimestamps,
            dataSink)
        , DataToBlockFlush_(std::min(BlockSize_, BufferSize_))
    {
        TCurrentTraceContextGuard traceGuard(TraceContext_);

        if (Options_->ConsiderMinRowRangeDataWeight) {
            DataToBlockFlush_ = std::max(MinRowRangeDataWeight, DataToBlockFlush_);
        }

        // Only scan-optimized version for now.
        THashMap<std::string, TDataBlockWriter*> groupBlockWriters;
        for (const auto& column : Schema_->Columns()) {
            if (column.Group() && groupBlockWriters.find(*column.Group()) == groupBlockWriters.end()) {
                auto blockWriter = std::make_unique<TDataBlockWriter>();
                groupBlockWriters[*column.Group()] = blockWriter.get();
                auto groupIndex = BlockWriters_.size();
                blockWriter->SetGroupIndex(groupIndex);
                BlockWriters_.emplace_back(std::move(blockWriter));
            }
        }

        auto getBlockWriter = [&] (const NTableClient::TColumnSchema& columnSchema) -> TDataBlockWriter* {
            if (columnSchema.Group()) {
                return groupBlockWriters[*columnSchema.Group()];
            } else {
                auto blockWriter = std::make_unique<TDataBlockWriter>();
                auto groupIndex = BlockWriters_.size();
                blockWriter->SetGroupIndex(groupIndex);
                BlockWriters_.emplace_back(std::move(blockWriter));
                return BlockWriters_.back().get();
            }
        };

        for (int columnIndex = 0; columnIndex < Schema_->GetColumnCount(); ++columnIndex) {
            const auto& columnSchema = Schema_->Columns()[columnIndex];
            ValueColumnWriters_.emplace_back(CreateUnversionedColumnWriter(
                columnIndex,
                columnSchema,
                getBlockWriter(columnSchema),
                Options_->MemoryUsageTracker,
                /*serializeFloatsAsDoubles*/ false,
                Config_->MaxSegmentValueCount));
        }

        if (!Schema_->IsStrict() || BlockWriters_.empty()) {
            // When we have empty strict schema, we create schemaless writer (trash writer) to fullfill the invariant
            // that at least one writer should be present.
            auto blockWriter = std::make_unique<TDataBlockWriter>();
            ValueColumnWriters_.emplace_back(CreateSchemalessColumnWriter(
                Schema_->GetColumnCount(),
                blockWriter.get(),
                Options_->MemoryUsageTracker));
            BlockWriters_.emplace_back(std::move(blockWriter));
        }

        YT_VERIFY(BlockWriters_.size() > 0);
    }

    bool Write(IUnversionedColumnarRowBatchPtr batch) override
    {
        TCurrentTraceContextGuard traceGuard(TraceContext_);
        auto columns = batch->MaterializeColumns();
        auto rowCount = batch->GetRowCount();
        ValidateColumnarBatch(columns, rowCount);
        auto statistics = CreateColumnarStatisticsAccumulator();
        std::vector<i64> fallbackWeights;
        auto weights = GetOrComputeColumnarRowWeights(batch, columns, &fallbackWeights);

        int startIndex = 0;
        while (startIndex < rowCount) {
            i64 weight = 0;
            int endIndex = startIndex;
            while (endIndex < rowCount && weight < DataToBlockFlush_) {
                weight += UpdateDataWeight(weights[endIndex++]);
            }

            WriteColumnarRange(columns, startIndex, endIndex - startIndex, &statistics);
            CaptureColumnarBoundaryKeys(columns, startIndex, endIndex);
            RowCount_.fetch_add(endIndex - startIndex, std::memory_order::relaxed);
            startIndex = endIndex;
            TryFlushBlock(LastKey_.Get());
        }
        statistics.Finish(rowCount);
        EmitColumnarSamples(columns, rowCount);
        return EncodingChunkWriter_->IsReady();
    }

    bool Write(TRange<TUnversionedRow> rows) override
    {
        TCurrentTraceContextGuard traceGuard(TraceContext_);

        int startRowIndex = 0;
        while (startRowIndex < std::ssize(rows)) {
            i64 weight = 0;
            int rowIndex = startRowIndex;
            for (; rowIndex < std::ssize(rows) && weight < DataToBlockFlush_; ++rowIndex) {
                weight += UpdateDataWeight(rows[rowIndex]);
            }

            auto range = TRange(rows.Begin() + startRowIndex, rows.Begin() + rowIndex);
            for (const auto& columnWriter : ValueColumnWriters_) {
                columnWriter->WriteUnversionedValues(range);
            }

            RowCount_.fetch_add(range.Size(), std::memory_order::relaxed);

            startRowIndex = rowIndex;

            TryFlushBlock(rows[rowIndex - 1]);
        }

        ProcessRowset(rows);

        return EncodingChunkWriter_->IsReady();
    }

    i64 GetCompressedDataSize() const override
    {
        i64 result = TUnversionedChunkWriterBase::GetCompressedDataSize();
        for (const auto& blockWriter : BlockWriters_) {
            result += blockWriter->GetCurrentSize();
        }
        return result;
    }

    i64 GetMetaSize() const override
    {
        i64 metaSize = 0;
        for (const auto& valueColumnWriter : ValueColumnWriters_) {
            metaSize += valueColumnWriter->GetMetaSize();
        }

        return metaSize + TUnversionedChunkWriterBase::GetMetaSize();
    }

private:
    std::vector<std::unique_ptr<TDataBlockWriter>> BlockWriters_;
    std::vector<std::unique_ptr<IValueColumnWriter>> ValueColumnWriters_;

    i64 DataToBlockFlush_;

    void ValidateColumnarBatch(
        TRange<const IUnversionedColumnarRowBatch::TColumn*> columns,
        int rowCount) const
    {
        ValidateColumnarWriteSchema(Schema_, Options_);
        YT_VERIFY(rowCount >= 0);
        YT_VERIFY(std::ssize(columns) == Schema_->GetColumnCount());
        for (int columnIndex = 0; columnIndex < std::ssize(columns); ++columnIndex) {
            YT_VERIFY(columns[columnIndex]);
            YT_VERIFY(columns[columnIndex]->Id == columnIndex);
            ValidateColumnForWrite(*columns[columnIndex], rowCount);
        }
    }

    void WriteColumnarRange(
        TRange<const IUnversionedColumnarRowBatch::TColumn*> columns,
        i64 startIndex,
        i64 valueCount,
        TColumnarStatisticsAccumulator* statistics)
    {
        if (columns.Empty()) {
            // The constructor creates a schemaless writer for an empty strict schema.
            // Write empty rows to it so the chunk retains its row count.
            YT_VERIFY(ValueColumnWriters_.size() == 1);
            ValueColumnWriters_.front()->WriteColumnarValues(
                IUnversionedColumnarRowBatch::TColumn{},
                startIndex,
                valueCount,
                [] (TUnversionedValue) { YT_ABORT(); });
            return;
        }

        const auto& schemaColumns = Schema_->Columns();
        auto validateAnyIsValidYson = Options_->ValidateAnyIsValidYson;
        for (int columnIndex = 0; columnIndex < std::ssize(columns); ++columnIndex) {
            const auto& columnSchema = schemaColumns[columnIndex];
            auto onValue = [&] (TUnversionedValue value) {
                ValidateStaticValue(value);
                ValidateValueType(
                    value,
                    columnSchema,
                    /*typeAnyAcceptsAllValues*/ true,
                    /*ignoreRequired*/ false,
                    validateAnyIsValidYson);
                statistics->Update(value);
            };
            ValueColumnWriters_[columnIndex]->WriteColumnarValues(
                *columns[columnIndex],
                startIndex,
                valueCount,
                onValue);
        }
    }

    EChunkFormat GetChunkFormat() const override
    {
        return EChunkFormat::TableUnversionedColumnar;
    }

    bool SupportBoundaryKeys() const override
    {
        return true;
    }

    void TryFlushBlock(TUnversionedRow lastRow)
    {
        while (true) {
            i64 totalSize = 0;
            i64 maxWriterSize = -1;
            int maxWriterIndex = -1;

            for (int i = 0; i < std::ssize(BlockWriters_); ++i) {
                auto size = BlockWriters_[i]->GetCurrentSize();
                totalSize += size;
                if (size > maxWriterSize) {
                    maxWriterIndex = i;
                    maxWriterSize = size;
                }
            }

            YT_VERIFY(maxWriterIndex >= 0);

            if (totalSize >= BufferSize_ ||
                maxWriterSize >= BlockSize_ ||
                DataWeightSinceLastBlockFlush_ >= Config_->MaxDataWeightBetweenBlocks)
            {
                FinishBlock(maxWriterIndex, lastRow);
            } else {
                DataToBlockFlush_ = std::min(BufferSize_ - totalSize, BlockSize_ - maxWriterSize);
                if (Options_->ConsiderMinRowRangeDataWeight) {
                    DataToBlockFlush_ = std::max(MinRowRangeDataWeight, DataToBlockFlush_);
                }
                break;
            }
        }
    }

    void FinishBlock(int blockWriterIndex, TUnversionedRow lastRow)
    {
        DataWeightSinceLastBlockFlush_ = 0;
        auto block = BlockWriters_[blockWriterIndex]->DumpBlock(BlockMetaExt_.data_blocks_size(), RowCount_.load(std::memory_order::relaxed));
        block.Meta.set_chunk_row_count(RowCount_.load(std::memory_order::relaxed));
        RegisterBlock(block, lastRow);
    }

    void DoClose() override
    {
        for (int i = 0; i < std::ssize(BlockWriters_); ++i) {
            if (BlockWriters_[i]->GetCurrentSize() > 0) {
                FinishBlock(i, LastKey_.Get());
            }
        }

        TUnversionedChunkWriterBase::DoClose();
    }

    void PrepareChunkMeta() override
    {
        TUnversionedChunkWriterBase::PrepareChunkMeta();

        NProto::TColumnMetaExt columnMetaExt;
        for (const auto& valueColumnWriter : ValueColumnWriters_) {
            *columnMetaExt.add_columns() = valueColumnWriter->ColumnMeta();
        }

        auto meta = EncodingChunkWriter_->GetMeta();
        meta->RegisterFinalizer([columnMetaExt = std::move(columnMetaExt)] (NChunkClient::TDeferredChunkMeta* meta) mutable {
            YT_VERIFY(meta->BlockIndexMapping());
            const auto& mapping = *meta->BlockIndexMapping();
            for (auto& column : *columnMetaExt.mutable_columns()) {
                for (auto& segment : *column.mutable_segments()) {
                    auto blockIndex = segment.block_index();
                    YT_VERIFY(blockIndex < std::ssize(mapping));
                    segment.set_block_index(mapping[blockIndex]);
                }
            }
            SetProtoExtension(meta->mutable_extensions(), columnMetaExt);
        });
    }
};

////////////////////////////////////////////////////////////////////////////////

ISchemalessChunkWriterPtr CreateSchemalessChunkWriter(
    TChunkWriterConfigPtr config,
    TChunkWriterOptionsPtr options,
    TTableSchemaPtr schema,
    TNameTablePtr nameTable,
    IChunkWriterPtr chunkWriter,
    IChunkWriter::TWriteBlocksOptions writeBlocksOptions,
    const std::optional<NChunkClient::TDataSink>& dataSink,
    const TChunkTimestamps& chunkTimestamps,
    IBlockCachePtr blockCache)
{
    auto chunkFormat = options->GetEffectiveChunkFormat(/*versioned*/ false);
    switch (chunkFormat) {
        case EChunkFormat::TableUnversionedSchemalessHorizontal:
            return New<TSchemalessChunkWriter>(
                std::move(config),
                std::move(options),
                std::move(chunkWriter),
                std::move(writeBlocksOptions),
                std::move(blockCache),
                std::move(schema),
                std::move(nameTable),
                chunkTimestamps,
                dataSink);
        case EChunkFormat::TableUnversionedColumnar:
            return New<TColumnUnversionedChunkWriter>(
                std::move(config),
                std::move(options),
                std::move(chunkWriter),
                std::move(writeBlocksOptions),
                std::move(blockCache),
                std::move(schema),
                std::move(nameTable),
                chunkTimestamps,
                dataSink);
        default:
            THROW_ERROR_EXCEPTION("Unsupported chunk format %Qlv",
                chunkFormat);
    }
}

////////////////////////////////////////////////////////////////////////////////

class TPartitionChunkWriter
    : public TUnversionedChunkWriterBase
{
public:
    TPartitionChunkWriter(
        TChunkWriterConfigPtr config,
        TChunkWriterOptionsPtr options,
        IChunkWriterPtr chunkWriter,
        IChunkWriter::TWriteBlocksOptions writeBlocksOptions,
        IBlockCachePtr blockCache,
        TTableSchemaPtr schema,
        TNameTablePtr nameTable,
        int partitionCount,
        const std::optional<NChunkClient::TDataSink>& dataSink)
        : TUnversionedChunkWriterBase(
            std::move(config),
            std::move(options),
            std::move(chunkWriter),
            std::move(writeBlocksOptions),
            std::move(blockCache),
            std::move(schema),
            std::move(nameTable),
            TChunkTimestamps(),
            dataSink)
    {
        PartitionsExt_.mutable_row_counts()->Resize(partitionCount, 0);
        PartitionsExt_.mutable_uncompressed_data_sizes()->Resize(partitionCount, 0);
    }

    bool WriteBlock(TBlock block)
    {
        TCurrentTraceContextGuard traceGuard(TraceContext_);

        i64 blockRowCount = block.Meta.row_count();
        i64 rowCount = RowCount_.fetch_add(blockRowCount, std::memory_order::relaxed) + blockRowCount;
        block.Meta.set_chunk_row_count(rowCount);

        // For partition chunks we may assume that data weight is equal to uncompressed data size.
        DataWeight_.fetch_add(block.Meta.uncompressed_size(), std::memory_order::relaxed);

        PartitionsExt_.set_row_counts(
            block.Meta.partition_index(),
            PartitionsExt_.row_counts(block.Meta.partition_index()) + block.Meta.row_count());

        PartitionsExt_.set_uncompressed_data_sizes(
            block.Meta.partition_index(),
            PartitionsExt_.uncompressed_data_sizes(block.Meta.partition_index()) + block.Meta.uncompressed_size());

        LargestPartitionRowCount_ = std::max(PartitionsExt_.row_counts(block.Meta.partition_index()), LargestPartitionRowCount_);

        // Don't store last block keys in partition chunks.
        RegisterBlock(block, TUnversionedRow());
        return EncodingChunkWriter_->IsReady();
    }

    bool SupportBoundaryKeys() const override
    {
        return false;
    }

    bool Write(TRange<TUnversionedRow> /*rows*/) override
    {
        // This method is never called for partition chunks.
        // Blocks are formed in the multi chunk writer.
        YT_ABORT();
    }

    i64 GetCompressedDataSize() const override
    {
        // Return uncompressed data size to make smaller chunks and better balance partition data
        // between HDDs. Also returning uncompressed data makes chunk switch deterministic,
        // since compression is asynchronous.
        return EncodingChunkWriter_->GetDataStatistics().uncompressed_data_size();
    }

    bool IsCloseDemanded() const override
    {
        return LargestPartitionRowCount_ > PartitionRowCountLimit;
    }

    i64 GetMetaSize() const override
    {
        return TUnversionedChunkWriterBase::GetMetaSize() +
            // PartitionsExt.
            2 * sizeof(i64) * PartitionsExt_.row_counts_size();
    }

private:
    TPartitionsExt PartitionsExt_;
    i64 LargestPartitionRowCount_ = 0;

    EChunkFormat GetChunkFormat() const override
    {
        return EChunkFormat::TableUnversionedSchemalessHorizontal;
    }

    void PrepareChunkMeta() override
    {
        TUnversionedChunkWriterBase::PrepareChunkMeta();

        YT_TLOG_DEBUG("Partition totals")
            .With("PartitionsExt", PartitionsExt_.ShortDebugString());

        auto meta = EncodingChunkWriter_->GetMeta();
        SetProtoExtension(meta->mutable_extensions(), PartitionsExt_);
    }
};

DECLARE_REFCOUNTED_CLASS(TPartitionChunkWriter)
DEFINE_REFCOUNTED_TYPE(TPartitionChunkWriter)

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

class TReorderedColumnarRowBatch
    : public IUnversionedColumnarRowBatch
{
public:
    TReorderedColumnarRowBatch(
        IUnversionedColumnarRowBatchPtr input,
        const TTableSchemaPtr& schema,
        TRange<const TColumn*> orderedColumns,
        bool castAnyToComposite,
        bool castCompositeToAny)
        : Input_(std::move(input))
        , Columns_(orderedColumns.size())
        , Dictionaries_(orderedColumns.size())
    {
        ColumnPointers_.reserve(orderedColumns.size());

        for (int index = 0; index < std::ssize(Columns_); ++index) {
            auto& column = Columns_[index];
            const auto& columnSchema = schema->Columns()[index];
            if (orderedColumns[index]) {
                column = *orderedColumns[index];
                auto type = GetWireType(column.Type);
                if ((castAnyToComposite && type == EValueType::Any &&
                     IsV3Composite(columnSchema.LogicalType())) ||
                    (castCompositeToAny && type == EValueType::Composite &&
                     columnSchema.GetWireType() == EValueType::Any))
                {
                    column.Type = columnSchema.LogicalType();
                    if (column.Dictionary) {
                        Dictionaries_[index] = *column.Dictionary->ValueColumn;
                        Dictionaries_[index].Type = column.Type;
                        column.Dictionary->ValueColumn = &Dictionaries_[index];
                    }
                }
            } else {
                column.StartIndex = 0;
                column.ValueCount = Input_->GetRowCount();
                column.Type = columnSchema.LogicalType();
            }
            column.Id = index;
            ColumnPointers_.push_back(&column);
        }
    }

    int GetRowCount() const override
    {
        return Input_->GetRowCount();
    }

    const TRowBatchDataWeights* FindDataWeights() const override
    {
        return Input_->FindDataWeights();
    }

    TRange<const TColumn*> MaterializeColumns() override
    {
        return ColumnPointers_;
    }

    TSharedRange<TUnversionedRow> MaterializeRows() override
    {
        THROW_ERROR_EXCEPTION("Reordered columnar batches cannot be materialized as rows");
    }

    TRange<TDictionaryId> GetRetiringDictionaryIds() const override
    {
        return Input_->GetRetiringDictionaryIds();
    }

private:
    const IUnversionedColumnarRowBatchPtr Input_;
    std::vector<TColumn> Columns_;
    std::vector<TColumn> Dictionaries_;
    std::vector<const TColumn*> ColumnPointers_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

struct TSchemalessChunkWriterTag {};

class TSchemalessMultiChunkWriterBase
    : public TNontemplateMultiChunkWriterBase
    , public ISchemalessMultiChunkWriter
{
public:
    TSchemalessMultiChunkWriterBase(
        TTableWriterConfigPtr config,
        TTableWriterOptionsPtr options,
        NNative::IClientPtr client,
        std::string localHostName,
        TCellTag cellTag,
        TTransactionId transactionId,
        TMasterTableSchemaId schemaId,
        TChunkListId parentChunkListId,
        TNameTablePtr nameTable,
        TTableSchemaPtr schema,
        TLegacyOwningKey lastKey,
        TTrafficMeterPtr trafficMeter,
        IThroughputThrottlerPtr throttler,
        IBlockCachePtr blockCache,
        TCallback<void(TKey, TKey)> boundaryKeysProcessor = {},
        TUnderlyingChunkWriterFactory underlyingChunkWriterFactory = {})
        : TNontemplateMultiChunkWriterBase(
            config,
            options,
            std::move(client),
            std::move(localHostName),
            cellTag,
            transactionId,
            schemaId,
            parentChunkListId,
            std::move(trafficMeter),
            std::move(throttler),
            std::move(blockCache),
            std::move(underlyingChunkWriterFactory))
        , Config_(std::move(config))
        , Options_(std::move(options))
        , NameTable_(std::move(nameTable))
        , Schema_(std::move(schema))
        , BoundaryKeysProcessor_(std::move(boundaryKeysProcessor))
        , LastKeyHolder_(std::move(lastKey))
        , RowBuffer_(New<TRowBuffer>(
            TSchemalessChunkWriterTag(),
            TChunkedMemoryPool::DefaultStartChunkSize,
            Options_->MemoryUsageTracker,
            /*allowMemoryOvercommit*/ true))
        , RowsDigestBuilder_(NameTable_)
    {
        if (Options_->EvaluateComputedColumns) {
            ColumnEvaluator_ = Client_->GetNativeConnection()->GetColumnEvaluatorCache()->Find(Schema_);
        }

        if (Options_->EnableSkynetSharing) {
            SkynetColumnEvaluator_ = New<TSkynetColumnEvaluator>(*Schema_);
        }

        if (LastKeyHolder_) {
            auto lastKeyHolderFixed = LegacyKeyToKeyFriendlyOwningRow(LastKeyHolder_, Options_->TableSchema->GetKeyColumnCount());
            if (LastKeyHolder_ != lastKeyHolderFixed) {
                YT_TLOG_DEBUG("Table last key fixed")
                    .WithFormat("LastKey", "%v -> %v", LastKeyHolder_, lastKeyHolderFixed);
                LastKeyHolder_ = lastKeyHolderFixed;
            }
            LastKey_ = TKey::FromRow(LastKeyHolder_);
            YT_TLOG_DEBUG("Writer is in sorted append mode")
                .With("LastKey", LastKey_);
        }

        if (Options_->TableSchema) {
            ValidateKeyColumnCount(
                Options_->TableSchema->GetKeyColumnCount(),
                Schema_->GetKeyColumnCount(),
                Options_->TableSchema->IsUniqueKeys());
        }
    }

    TFuture<void> Close() override
    {
        return Error_.IsOK()
            ? TNontemplateMultiChunkWriterBase::Close()
            : MakeFuture(Error_);
    }

    TFuture<void> GetReadyEvent() override
    {
        if (Error_.IsOK()) {
            return TNontemplateMultiChunkWriterBase::GetReadyEvent();
        } else {
            return MakeFuture(Error_);
        }
    }

    const TNameTablePtr& GetNameTable() const override
    {
        return NameTable_;
    }

    const TTableSchemaPtr& GetSchema() const override
    {
        return Schema_;
    }

protected:
    const TTableWriterConfigPtr Config_;
    const TTableWriterOptionsPtr Options_;
    const TNameTablePtr NameTable_;
    const TTableSchemaPtr Schema_;
    const TCallback<void(TKey, TKey)> BoundaryKeysProcessor_;

    TError Error_;

    virtual TNameTablePtr GetChunkNameTable() = 0;

    void ResetIdMapping()
    {
        IdMapping_.clear();
    }

    // Even schema-ordered Arrow batches use consumer name-table IDs and may omit columns.
    // Map IDs through stable names to chunk-schema order; the wrapper fills missing columns
    // with nulls and applies the enabled Any/Composite casts.
    IUnversionedColumnarRowBatchPtr ReorderColumns(IUnversionedColumnarRowBatchPtr batch)
    {
        ValidateColumnarWriteSchema(Schema_, Options_);
        if (Options_->ComputeDigest) {
            THROW_ERROR_EXCEPTION("Row digests are not supported for columnar writes");
        }
        ValidateColumnCount(Schema_->GetColumnCount());

        auto rowCount = batch->GetRowCount();
        YT_VERIFY(rowCount >= 0);

        std::vector<const IUnversionedColumnarRowBatch::TColumn*> ordered(
            Schema_->GetColumnCount());
        for (const auto* column : batch->MaterializeColumns()) {
            YT_VERIFY(column);
            ValidateColumnForWrite(*column, rowCount);
            const auto& name = NameTable_->GetNameOrThrow(column->Id);
            auto stableName = Schema_->GetNameMapping().NameToStableName(name);
            auto id = GetChunkNameTable()->GetIdOrRegisterName(stableName.Underlying());
            if (id >= std::ssize(ordered)) {
                THROW_ERROR_EXCEPTION("Unknown column in strict schema")
                    .With("column", name);
            }
            if (ordered[id]) {
                THROW_ERROR_EXCEPTION("Duplicate column in columnar batch")
                    .With("column", name);
            }
            ordered[id] = column;
        }
        auto result = New<TReorderedColumnarRowBatch>(
            std::move(batch),
            Schema_,
            ordered,
            Options_->CastAnyToComposite,
            Options_->CastCompositeToAny);
        ProcessColumnarKeys(result);

        return result;
    }

    std::vector<TUnversionedRow> ReorderAndValidateRows(TRange<TUnversionedRow> rows)
    {
        RowBuffer_->Clear();

        std::vector<TUnversionedRow> result;
        result.reserve(rows.Size());

        for (size_t rowIndex = 0; rowIndex < rows.Size(); ++rowIndex) {
            auto row = rows[rowIndex];

            if (!row) {
                THROW_ERROR_EXCEPTION("Unexpected null row")
                    .With("row_index", rowIndex);
            }

            ValidateDuplicateIds(row);

            int columnCount = Schema_->GetColumnCount();
            int additionalColumnCount = Schema_->IsStrict()
                ? (Options_->VersionedWriteOptions.WriteMode == EVersionedIOMode::LatestTimestamp
                       ? Schema_->GetValueColumnCount()
                       : 0)
                : row.GetCount();
            int maxColumnCount = columnCount + additionalColumnCount;
            auto mutableRow = RowBuffer_->AllocateUnversioned(maxColumnCount);

            for (int i = 0; i < columnCount; ++i) {
                // Id for schema columns in chunk name table always coincide with column index in schema.
                mutableRow[i] = MakeUnversionedSentinelValue(EValueType::Null, i);
            }

            for (const auto* valueIt = row.Begin(); valueIt != row.End(); ++valueIt) {
                if (IdMapping_.size() <= valueIt->Id) {
                    IdMapping_.resize(valueIt->Id + 1, -1);
                }

                if (IdMapping_[valueIt->Id] == -1) {
                    const auto& name = NameTable_->GetNameOrThrow(valueIt->Id);
                    auto stableName = Schema_->GetNameMapping().NameToStableName(name);
                    IdMapping_[valueIt->Id] = GetChunkNameTable()->GetIdOrRegisterName(stableName.Underlying());
                }

                int id = IdMapping_[valueIt->Id];
                if (id < std::ssize(Schema_->Columns())) {
                    // Validate schema column types.
                    mutableRow[id] = *valueIt;
                    mutableRow[id].Id = id;
                } else {
                    // Validate non-schema columns for
                    if (Schema_->IsStrict() && id >= maxColumnCount) {
                        THROW_ERROR_EXCEPTION(
                            EErrorCode::SchemaViolation,
                            "Unknown column %Qv in strict schema",
                            NameTable_->GetName(valueIt->Id));
                    }

                    mutableRow[columnCount] = *valueIt;
                    mutableRow[columnCount].Id = id;
                    ++columnCount;
                }
            }

            if (Options_->CastAnyToComposite) {
                for (int i = 0; i < std::ssize(Schema_->Columns()); ++i) {
                    const auto& column = Schema_->Columns()[i];
                    if (IsV3Composite(column.LogicalType()) && mutableRow[i].Type == EValueType::Any) {
                        mutableRow[i].Type = EValueType::Composite;
                    }
                }
            }

            if (Options_->CastCompositeToAny) {
                for (int index = 0; index < std::ssize(Schema_->Columns()); ++index) {
                    const auto& column = Schema_->Columns()[index];
                    if (column.GetWireType() == EValueType::Any && mutableRow[index].Type == EValueType::Composite) {
                        mutableRow[index].Type = EValueType::Any;
                    }
                }
            }

            // Now mutableRow contains all values that schema knows about.
            // And we can check types and check that all required fields are set.
            for (int i = 0; i < std::ssize(Schema_->Columns()); ++i) {
                const auto& column = Schema_->Columns()[i];
                ValidateValueType(
                    mutableRow[i],
                    column,
                    /*typeAnyAcceptsAllValues*/ true,
                    /*isRequired*/ false,
                    Options_->ValidateAnyIsValidYson);
            }

            ValidateColumnCount(columnCount);
            mutableRow.SetCount(columnCount);

            EvaluateComputedColumns(mutableRow);
            EvaluateSkynetColumns(mutableRow, rowIndex + 1 == rows.Size());

            if (Options_->ComputeDigest) {
                RowsDigestBuilder_.ProcessRow(row);
            }

            result.push_back(mutableRow);
        }

        ValidateSortOrderAndUniqueness(result);
        MaybeProcessBoundaryKeys(result);
        return result;
    }

private:
    TUnversionedOwningRowBuilder KeyBuilder_;
    TUnversionedOwningRow LastKeyHolder_;
    std::optional<TKey> LastKey_;

    bool IsFirstRow_ = true;

    const TRowBufferPtr RowBuffer_;

    TColumnEvaluatorPtr ColumnEvaluator_;
    TSkynetColumnEvaluatorPtr SkynetColumnEvaluator_;

    // Maps global name table indexes into chunk name table indexes.
    std::vector<int> IdMapping_;

    // For duplicate id validation.
    TCompactVector<i64, TypicalColumnCount> IdValidationMarks_;
    i64 CurrentIdValidationMark_ = 1;

    TRowsDigestBuilder RowsDigestBuilder_;

    std::optional<TRowsDigest> GetDigest() const override
    {
        if (!Options_->ComputeDigest) {
            return std::nullopt;
        }
        return RowsDigestBuilder_.GetDigest();
    }

    void EvaluateComputedColumns(TMutableUnversionedRow row)
    {
        if (ColumnEvaluator_) {
            ColumnEvaluator_->EvaluateKeys(row, RowBuffer_, /*preserveColumnsIds*/ false);
        }
    }

    void EvaluateSkynetColumns(TMutableUnversionedRow row, bool isLastRow)
    {
        if (SkynetColumnEvaluator_) {
            SkynetColumnEvaluator_->ValidateAndComputeHashes(row, RowBuffer_, isLastRow);
        }
    }

    void ValidateColumnCount(int columnCount)
    {
        if (!Options_->ValidateColumnCount || columnCount < MaxColumnId) {
            return;
        }

        THROW_ERROR_EXCEPTION("Too many columns in row")
            .With("column_count", columnCount)
            .With("max_column_count", MaxColumnId);
    }

    void ValidateDuplicateIds(TUnversionedRow row)
    {
        if (!Options_->ValidateDuplicateIds) {
            return;
        }

        auto mark = CurrentIdValidationMark_++;
        for (const auto* value = row.Begin(); value != row.End(); ++value) {
            auto id = value->Id;
            if (id >= IdValidationMarks_.size()) {
                IdValidationMarks_.resize(std::max(IdValidationMarks_.size() * 2, static_cast<size_t>(id) + 1));
            }
            auto& idMark = IdValidationMarks_[id];
            if (idMark == mark) {
                auto name = NameTable_->GetNameOrThrow(id);
                THROW_ERROR_EXCEPTION("Duplicate column %Qv in unversioned row", name)
                    .With("id", id);
            }
            idMark = mark;
        }
    }

    void MaybeProcessBoundaryKeys(const std::vector<TUnversionedRow>& rows)
    {
        if (!BoundaryKeysProcessor_ || !Schema_->IsSorted()) {
            return;
        }

        auto minKey = TKey::FromRow(rows.front(), Schema_->GetKeyColumnCount());
        auto maxKey = TKey::FromRow(rows.back(), Schema_->GetKeyColumnCount());

        BoundaryKeysProcessor_(std::move(minKey), std::move(maxKey));
    }

    void ValidateSortOrderAndUniqueness(const std::vector<TUnversionedRow>& rows)
    {
        ValidateSortOrderAndUniqueness(std::ssize(rows), [&] (int index) {
            return rows[index];
        });
    }

    void ProcessColumnarKeys(const IUnversionedColumnarRowBatchPtr& batch)
    {
        ValidateColumnarKeys(batch);

        if (BoundaryKeysProcessor_ && Schema_->IsSorted() && !batch->IsEmpty()) {
            auto keyColumns = batch->MaterializeColumns().Slice(0, Schema_->GetKeyColumnCount());
            auto firstKey = MaterializeRow(keyColumns, /*rowIndex*/ 0);
            auto lastKey = MaterializeRow(keyColumns, batch->GetRowCount() - 1);
            BoundaryKeysProcessor_(TKey::FromRow(firstKey), TKey::FromRow(lastKey));
        }
    }

    void ValidateColumnarKeys(const IUnversionedColumnarRowBatchPtr& batch)
    {
        if ((!Options_->ValidateSorted && !Options_->ValidateKeyWeight) ||
            !Schema_->IsSorted() || batch->IsEmpty())
        {
            return;
        }

        auto columns = batch->MaterializeColumns();
        auto keyColumnCount = Schema_->GetKeyColumnCount();
        auto buffer = New<TRowBuffer>();

        // Comparisons of rows (0, 1), (1, 2), etc. share a key.
        // Store each key in slot rowIndex % 2, so consecutive rows use different slots.
        // When moving to the next pair, overwrite the older key and keep the shared key.
        // Check the cached row index to avoid reading and validating a key twice.
        std::array keyRows{
            buffer->AllocateUnversioned(keyColumnCount),
            buffer->AllocateUnversioned(keyColumnCount),
        };
        std::array<int, 2> cachedIndexes{-1, -1};
        auto getAndValidateRow = [&] (int rowIndex) {
            auto slot = rowIndex % 2;
            if (cachedIndexes[slot] != rowIndex) {
                i64 keyWeight = 1;
                for (int index = 0; index < keyColumnCount; ++index) {
                    auto value = ReadColumnarValue(*columns[index], rowIndex);
                    ValidateStaticValue(value);
                    ValidateValueType(
                        value,
                        Schema_->Columns()[index],
                        /*typeAnyAcceptsAllValues*/ true,
                        /*ignoreRequired*/ false,
                        Options_->ValidateAnyIsValidYson);
                    keyRows[slot][index] = value;
                    keyWeight += GetDataWeight(value);
                }
                ValidateKeyWeight(keyWeight, Config_, Options_);

                cachedIndexes[slot] = rowIndex;
            }

            return TUnversionedRow(keyRows[slot]);
        };
        if (Options_->ValidateSorted) {
            ValidateSortOrderAndUniqueness(batch->GetRowCount(), getAndValidateRow);
        } else {
            for (int rowIndex = 0; rowIndex < batch->GetRowCount(); ++rowIndex) {
                getAndValidateRow(rowIndex);
            }
        }
    }

    void ValidateSortOrderAndUniqueness(int rowCount, const NMpl::CInvocable<TUnversionedRow(int)> auto& getRow)
    {
        if (!Options_->ValidateSorted || rowCount == 0) {
            return;
        }

        // Table schema and chunk schema might differ, but table schema is never stricter
        // than chunk schema. Rows order and uniqueness inside chunk is validated according to
        // chunk schema however last row of some chunk and first row of next chunk are validated
        // according to table schema.
        if (LastKey_ && IsFirstRow_) {
            auto tableSchema = Options_->TableSchema;
            // If table schema is not defined explicitly, chunk schema is used instead.
            if (!tableSchema) {
                tableSchema = Schema_;
            }

            if (tableSchema->IsSorted()) {
                auto firstKey = TKey::FromRow(getRow(0), tableSchema->GetKeyColumnCount());
                ValidateSortOrderAndUniqueness(
                    *LastKey_,
                    firstKey,
                    tableSchema->ToComparator(),
                    tableSchema->IsUniqueKeys());
            }
        } else if (LastKey_) {
            YT_VERIFY(!IsFirstRow_);
            if (Schema_->IsSorted()) {
                auto firstKey = TKey::FromRow(getRow(0), Schema_->GetKeyColumnCount());
                ValidateSortOrderAndUniqueness(
                    *LastKey_,
                    firstKey,
                    Schema_->ToComparator(),
                    Schema_->IsUniqueKeys());
            }
        }

        if (Schema_->IsSorted()) {
            auto comparator = Schema_->ToComparator();
            for (int rowIndex = 0; rowIndex + 1 < rowCount; ++rowIndex) {
                auto currentKey = TKey::FromRow(getRow(rowIndex), Schema_->GetKeyColumnCount());
                auto nextKey = TKey::FromRow(getRow(rowIndex + 1), Schema_->GetKeyColumnCount());
                ValidateSortOrderAndUniqueness(
                    currentKey,
                    nextKey,
                    comparator,
                    Schema_->IsUniqueKeys());
            }

            auto lastKey = getRow(rowCount - 1);
            for (int keyColumnIndex = 0; keyColumnIndex < Schema_->GetKeyColumnCount(); ++keyColumnIndex) {
                KeyBuilder_.AddValue(lastKey[keyColumnIndex]);
            }
            LastKeyHolder_ = KeyBuilder_.FinishRow();
            LastKey_ = TKey::FromRow(LastKeyHolder_);
        }

        IsFirstRow_ = false;
    }

    void ValidateSortOrderAndUniqueness(
        TKey currentKey,
        TKey nextKey,
        const TComparator& comparator,
        bool checkKeysUniqueness)
    {
        int comparisonResult = comparator.CompareKeys(currentKey, nextKey);

        if (comparisonResult < 0) {
            return;
        }

        checkKeysUniqueness &= Options_->ValidateUniqueKeys;
        if (comparisonResult == 0 && !checkKeysUniqueness) {
            return;
        }

        TError error;
        if (comparisonResult == 0) {
            YT_VERIFY(checkKeysUniqueness);
            error = TError(NTableClient::EErrorCode::UniqueKeyViolation,
                "Duplicate key %v",
                currentKey);
        } else {
            error = TError(NTableClient::EErrorCode::SortOrderViolation,
                "Sort order violation: %v > %v",
                currentKey,
                nextKey)
                .With("comparator", comparator);
            if (Options_->ExplodeOnValidationError) {
                YT_TLOG_FATAL("Sort order violation")
                    .With(error);
            }
        }

        THROW_ERROR_EXCEPTION(error);
    }
};

////////////////////////////////////////////////////////////////////////////////

class TPartitionMultiChunkWriter
    : public TSchemalessMultiChunkWriterBase
{
public:
    TPartitionMultiChunkWriter(
        TTableWriterConfigPtr config,
        TTableWriterOptionsPtr options,
        NNative::IClientPtr client,
        std::string localHostName,
        TCellTag cellTag,
        TTransactionId transactionId,
        TMasterTableSchemaId schemaId,
        TChunkListId parentChunkListId,
        TNameTablePtr nameTable,
        TTableSchemaPtr schema,
        IPartitionerPtr partitioner,
        TTrafficMeterPtr trafficMeter,
        IThroughputThrottlerPtr throttler,
        IBlockCachePtr blockCache,
        const std::optional<NChunkClient::TDataSink>& dataSink,
        IChunkWriter::TWriteBlocksOptions writeBlocksOptions)
        : TSchemalessMultiChunkWriterBase(
            config,
            options,
            std::move(client),
            std::move(localHostName),
            cellTag,
            transactionId,
            schemaId,
            parentChunkListId,
            std::move(nameTable),
            std::move(schema),
            TLegacyOwningKey(),
            std::move(trafficMeter),
            std::move(throttler),
            blockCache)
        , Partitioner_(std::move(partitioner))
        , BlockSize_(GetWriteBlockSize(Config_, Options_))
        , BufferSize_(GetWriteBufferSize(Config_, Options_))
        , BlockReserveSize_(std::max(BufferSize_ / Partitioner_->GetPartitionCount() / 2, i64(1)))
    {
        YT_VERIFY(BlockSize_ > 0);
        YT_VERIFY(BufferSize_ > 0);

        Logger.AddTag("PartitionMultiChunkWriterId", TGuid::Create());

        int partitionCount = Partitioner_->GetPartitionCount();
        BlockWriters_.reserve(partitionCount);

        for (int partitionIndex = 0; partitionIndex < partitionCount; ++partitionIndex) {
            BlockWriters_.emplace_back(new THorizontalBlockWriter(Schema_, Options_->MemoryUsageTracker, BlockReserveSize_));
            CurrentBufferCapacity_ += BlockWriters_.back()->GetCapacity();
        }

        ChunkWriterFactory_ = [
            config = std::move(config),
            options = std::move(options),
            blockCache = std::move(blockCache),
            schema = Schema_,
            writeBlocksOptions = std::move(writeBlocksOptions),
            partitionCount,
            dataSink
        ] (IChunkWriterPtr underlyingWriter) {
            return New<TPartitionChunkWriter>(
                config,
                options,
                std::move(underlyingWriter),
                writeBlocksOptions,
                blockCache,
                schema,
                /*nameTable*/ nullptr,
                partitionCount,
                dataSink);
        };
    }

    bool Write(TRange<TUnversionedRow> rows) override
    {
        YT_VERIFY(!SwitchingSession_.load());

        if (!Error_.IsOK()) {
            return false;
        }

        try {
            auto reorderedRows = ReorderAndValidateRows(rows);

            for (auto row : reorderedRows) {
                WriteRow(row);
            }

            // Return true if current writer is ready for more data and
            // we didn't switch to the next chunk.
            bool readyForMore = DumpLargeBlocks();
            bool switched = TrySwitchSession();
            return readyForMore && !switched;
        } catch (const std::exception& ex) {
            Error_ = TError(ex);
            YT_TLOG_WARNING("Partition multi chunk writer failed")
                .With(Error_);
            return false;
        }
    }

    TFuture<void> Close() override
    {
        return BIND(&TPartitionMultiChunkWriter::DoClose, MakeStrong(this))
            .AsyncVia(TDispatcher::Get()->GetWriterInvoker())
            .Run();
    }

private:
    const IPartitionerPtr Partitioner_;
    const i64 BlockSize_;
    const i64 BufferSize_;
    const i64 BlockReserveSize_;

    std::function<TPartitionChunkWriterPtr(IChunkWriterPtr)> ChunkWriterFactory_;

    THashSet<int> LargePartitions_;
    std::vector<std::unique_ptr<THorizontalBlockWriter>> BlockWriters_;

    TNameTablePtr ChunkNameTable_;

    i64 CurrentBufferCapacity_ = 0;

    TPartitionChunkWriterPtr CurrentWriter_;

    TError Error_;

    IChunkWriterBasePtr CreateTemplateWriter(IChunkWriterPtr underlyingWriter) override
    {
        CurrentWriter_ = ChunkWriterFactory_(std::move(underlyingWriter));
        // Since we form blocks outside chunk writer, we must synchronize name tables between different chunks.
        if (ChunkNameTable_) {
            for (int id = 0; id < ChunkNameTable_->GetSize(); ++id) {
                YT_VERIFY(CurrentWriter_->GetNameTable()->GetIdOrRegisterName(ChunkNameTable_->GetName(id)) == id);
            }
        }
        ChunkNameTable_ = CurrentWriter_->GetNameTable();
        return CurrentWriter_;
    }

    TNameTablePtr GetChunkNameTable() override
    {
        return ChunkNameTable_;
    }

    void DoClose()
    {
        if (!Error_.IsOK()) {
            THROW_ERROR Error_;
        }

        for (int partitionIndex = 0; partitionIndex < Partitioner_->GetPartitionCount(); ++partitionIndex) {
            auto& blockWriter = BlockWriters_[partitionIndex];
            if (blockWriter->GetRowCount() > 0) {
                bool readyForMore = FlushBlock(partitionIndex);
                bool switched = TrySwitchSession();

                if (!readyForMore || switched) {
                    WaitFor(GetReadyEvent())
                        .ThrowOnError();
                }
            }
        }

        WaitFor(TNontemplateMultiChunkWriterBase::Close())
            .ThrowOnError();
    }

    void WriteRow(TUnversionedRow row)
    {
        i64 weight = NTableClient::GetDataWeight(row);
        ValidateRowWeight(weight, Config_, Options_);

        auto partitionIndex = Partitioner_->GetPartitionIndex(row);
        auto& blockWriter = BlockWriters_[partitionIndex];

        CurrentBufferCapacity_ -= blockWriter->GetCapacity();

        blockWriter->WriteRow(row);

        CurrentBufferCapacity_ += blockWriter->GetCapacity();

        if (blockWriter->GetRowCount() >= PartitionRowCountThreshold ||
            blockWriter->GetBlockSize() > BlockSize_)
        {
            LargePartitions_.insert(partitionIndex);
        }
    }

    bool DumpLargeBlocks()
    {
        bool readyForMore = true;
        for (auto partitionIndex : LargePartitions_) {
            readyForMore = FlushBlock(partitionIndex);
        }
        LargePartitions_.clear();

        while (CurrentBufferCapacity_ > BufferSize_) {
            i64 largestPartitionSize = -1;
            int largestPartitionIndex = -1;
            for (int partitionIndex = 0; partitionIndex < std::ssize(BlockWriters_); ++partitionIndex) {
                auto& blockWriter = BlockWriters_[partitionIndex];
                if (blockWriter->GetBlockSize() > largestPartitionSize) {
                    largestPartitionSize = blockWriter->GetBlockSize();
                    largestPartitionIndex = partitionIndex;
                }
            }

            readyForMore = FlushBlock(largestPartitionIndex);
        }

        return readyForMore;
    }

    bool FlushBlock(int partitionIndex)
    {
        auto& blockWriter = BlockWriters_[partitionIndex];
        CurrentBufferCapacity_ -= blockWriter->GetCapacity();

        auto block = blockWriter->FlushBlock();
        block.Meta.set_partition_index(partitionIndex);
        blockWriter.reset(new THorizontalBlockWriter(Schema_, Options_->MemoryUsageTracker, BlockReserveSize_));
        CurrentBufferCapacity_ += blockWriter->GetCapacity();

        YT_TLOG_DEBUG("Flushing partition block")
            .With("PartitionIndex", partitionIndex)
            .With("BlockSize", block.Meta.uncompressed_size())
            .With("BlockRowCount", block.Meta.row_count())
            .With("CurrentBufferCapacity", CurrentBufferCapacity_);

        return CurrentWriter_->WriteBlock(std::move(block));
    }
};

////////////////////////////////////////////////////////////////////////////////

ISchemalessMultiChunkWriterPtr CreatePartitionMultiChunkWriter(
    TTableWriterConfigPtr config,
    TTableWriterOptionsPtr options,
    TNameTablePtr nameTable,
    TTableSchemaPtr schema,
    NNative::IClientPtr client,
    std::string localHostName,
    TCellTag cellTag,
    TTransactionId transactionId,
    TMasterTableSchemaId schemaId,
    TChunkListId parentChunkListId,
    IPartitionerPtr partitioner,
    const std::optional<NChunkClient::TDataSink>& dataSink,
    IChunkWriter::TWriteBlocksOptions writeBlocksOptions,
    TTrafficMeterPtr trafficMeter,
    IThroughputThrottlerPtr throttler,
    IBlockCachePtr blockCache)
{
    return New<TPartitionMultiChunkWriter>(
        std::move(config),
        std::move(options),
        std::move(client),
        std::move(localHostName),
        cellTag,
        transactionId,
        schemaId,
        parentChunkListId,
        std::move(nameTable),
        std::move(schema),
        std::move(partitioner),
        std::move(trafficMeter),
        std::move(throttler),
        std::move(blockCache),
        dataSink,
        std::move(writeBlocksOptions));
}

////////////////////////////////////////////////////////////////////////////////

class TSchemalessMultiChunkWriter
    : public TSchemalessMultiChunkWriterBase
    , public IColumnarUnversionedWriter
{
public:
    TSchemalessMultiChunkWriter(
        TTableWriterConfigPtr config,
        TTableWriterOptionsPtr options,
        NNative::IClientPtr client,
        std::string localHostName,
        TCellTag cellTag,
        TTransactionId transactionId,
        TMasterTableSchemaId schemaId,
        TChunkListId parentChunkListId,
        std::function<ISchemalessChunkWriterPtr(IChunkWriterPtr)> createChunkWriter,
        TNameTablePtr nameTable,
        TTableSchemaPtr schema,
        TLegacyOwningKey lastKey,
        TTrafficMeterPtr trafficMeter,
        IThroughputThrottlerPtr throttler,
        IBlockCachePtr blockCache,
        TCallback<void(TKey, TKey)> boundaryKeysProcessor,
        TUnderlyingChunkWriterFactory underlyingChunkWriterFactory)
        : TSchemalessMultiChunkWriterBase(
            std::move(config),
            std::move(options),
            std::move(client),
            std::move(localHostName),
            cellTag,
            transactionId,
            schemaId,
            parentChunkListId,
            std::move(nameTable),
            std::move(schema),
            std::move(lastKey),
            std::move(trafficMeter),
            std::move(throttler),
            std::move(blockCache),
            std::move(boundaryKeysProcessor),
            std::move(underlyingChunkWriterFactory))
        , CreateChunkWriter_(std::move(createChunkWriter))
    { }

    bool Write(IUnversionedColumnarRowBatchPtr batch) override
    {
        if (!Error_.IsOK()) {
            return false;
        }
        YT_VERIFY(!SwitchingSession_.load());

        try {
            auto reorderedBatch = ReorderColumns(std::move(batch));
            auto* columnarWriter = VerifyDynamicCast<IColumnarUnversionedWriter*>(
                CurrentWriter_.Get());
            bool readyForMore = columnarWriter->Write(std::move(reorderedBatch));
            bool switched = TrySwitchSession();
            return readyForMore && !switched;
        } catch (const std::exception& ex) {
            Error_ = TError(ex);
            return false;
        }
    }

    bool Write(TRange<TUnversionedRow> rows) override
    {
        if (!Error_.IsOK()) {
            return false;
        }
        YT_VERIFY(!SwitchingSession_.load());

        try {
            auto reorderedRows = ReorderAndValidateRows(rows);

            // Return true if current writer is ready for more data and
            // we didn't switch to the next chunk.
            bool readyForMore = CurrentWriter_->Write(reorderedRows);
            bool switched = TrySwitchSession();
            return readyForMore && !switched;
        } catch (const std::exception& ex) {
            Error_ = TError(ex);
            return false;
        }
    }

private:
    const std::function<ISchemalessChunkWriterPtr(IChunkWriterPtr)> CreateChunkWriter_;

    ISchemalessChunkWriterPtr CurrentWriter_;

    TNameTablePtr GetChunkNameTable() override
    {
        return CurrentWriter_->GetNameTable();
    }

    IChunkWriterBasePtr CreateTemplateWriter(IChunkWriterPtr underlyingWriter) override
    {
        CurrentWriter_ = CreateChunkWriter_(underlyingWriter);
        ResetIdMapping();
        return CurrentWriter_;
    }
};

////////////////////////////////////////////////////////////////////////////////

template <class TTag>
class TVersionedSchemalessMultiChunkWriterBase
    : public TSchemalessMultiChunkWriterBase
{
public:
    TVersionedSchemalessMultiChunkWriterBase(
        TTableWriterConfigPtr config,
        TTableWriterOptionsPtr options,
        NNative::IClientPtr client,
        std::string localHostName,
        TCellTag cellTag,
        TTransactionId transactionId,
        TMasterTableSchemaId schemaId,
        TChunkListId parentChunkListId,
        std::function<IVersionedChunkWriterPtr(IChunkWriterPtr)> createChunkWriter,
        TNameTablePtr nameTable,
        TTableSchemaPtr logicalSchema,
        TTableSchemaPtr physicalSchema,
        TLegacyOwningKey lastKey,
        TTrafficMeterPtr trafficMeter,
        IThroughputThrottlerPtr throttler,
        IBlockCachePtr blockCache,
        TCallback<void(TKey, TKey)> boundaryKeysProcessor,
        TUnderlyingChunkWriterFactory underlyingChunkWriterFactory)
        : TSchemalessMultiChunkWriterBase(
            std::move(config),
            std::move(options),
            std::move(client),
            std::move(localHostName),
            cellTag,
            transactionId,
            schemaId,
            parentChunkListId,
            std::move(nameTable),
            std::move(logicalSchema),
            std::move(lastKey),
            std::move(trafficMeter),
            std::move(throttler),
            std::move(blockCache),
            std::move(boundaryKeysProcessor),
            std::move(underlyingChunkWriterFactory))
        , RowBuffer_(New<TRowBuffer>(
            TTag(),
            TChunkedMemoryPool::DefaultStartChunkSize,
            Options_->MemoryUsageTracker,
            /*allowMemoryOvercommit*/ true))
        , PhysicalSchema_(std::move(physicalSchema))
        , CreateChunkWriter_(std::move(createChunkWriter))
        , ChunkNameTable_(TNameTable::FromSchemaStable(*Schema_))
    { }

    bool Write(TRange<TUnversionedRow> rows) override
    {
        YT_VERIFY(!SwitchingSession_.load());

        try {
            auto reorderedRows = ReorderAndValidateRows(rows);

            RowBuffer_->Clear();
            std::vector<TVersionedRow> versionedRows;
            versionedRows.reserve(reorderedRows.size());
            for (const auto& row : reorderedRows) {
                versionedRows.push_back(MakeVersionedRow(row));
            }

            // Return true if current writer is ready for more data and
            // we didn't switch to the next chunk.
            bool readyForMore = CurrentWriter_->Write(versionedRows);
            bool switched = TrySwitchSession();
            return readyForMore && !switched;
        } catch (const std::exception& ex) {
            Error_ = TError(ex);
            return false;
        }
    }

protected:
    TRowBufferPtr RowBuffer_;
    TTableSchemaPtr PhysicalSchema_;

private:
    const std::function<IVersionedChunkWriterPtr(IChunkWriterPtr)> CreateChunkWriter_;
    TNameTablePtr ChunkNameTable_;

    IVersionedChunkWriterPtr CurrentWriter_;

    TNameTablePtr GetChunkNameTable() override
    {
        return ChunkNameTable_;
    }

    IChunkWriterBasePtr CreateTemplateWriter(IChunkWriterPtr underlyingWriter) override
    {
        CurrentWriter_ = CreateChunkWriter_(underlyingWriter);
        ResetIdMapping();
        return CurrentWriter_;
    }

    virtual TVersionedRow MakeVersionedRow(const TUnversionedRow row) = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct TUnversionedUpdateMultiChunkWriterTag
{ };

class TUnversionedUpdateMultiChunkWriter
    : public TVersionedSchemalessMultiChunkWriterBase<TUnversionedUpdateMultiChunkWriterTag>
{
public:
    TUnversionedUpdateMultiChunkWriter(
        TTableWriterConfigPtr config,
        TTableWriterOptionsPtr options,
        NNative::IClientPtr client,
        std::string localHostName,
        TCellTag cellTag,
        TTransactionId transactionId,
        TMasterTableSchemaId schemaId,
        TChunkListId parentChunkListId,
        std::function<IVersionedChunkWriterPtr(IChunkWriterPtr)> createChunkWriter,
        TNameTablePtr nameTable,
        TTableSchemaPtr schema,
        TLegacyOwningKey lastKey,
        TTrafficMeterPtr trafficMeter,
        IThroughputThrottlerPtr throttler,
        IBlockCachePtr blockCache,
        TCallback<void(TKey, TKey)> boundaryKeysProcessor,
        TUnderlyingChunkWriterFactory underlyingChunkWriterFactory)
        : TVersionedSchemalessMultiChunkWriterBase<TUnversionedUpdateMultiChunkWriterTag>(
            std::move(config),
            std::move(options),
            std::move(client),
            std::move(localHostName),
            cellTag,
            transactionId,
            schemaId,
            parentChunkListId,
            std::move(createChunkWriter),
            std::move(nameTable),
            schema->ToUnversionedUpdate(),
            schema,
            std::move(lastKey),
            std::move(trafficMeter),
            std::move(throttler),
            std::move(blockCache),
            std::move(boundaryKeysProcessor),
            std::move(underlyingChunkWriterFactory))
    { }

private:
    EUnversionedUpdateDataFlags FlagsFromValue(TUnversionedValue value) const
    {
        return value.Type == EValueType::Null
            ? EUnversionedUpdateDataFlags{}
            : FromUnversionedValue<EUnversionedUpdateDataFlags>(value);
    }

    int ToOriginalId(int id, int keyColumnCount) const
    {
        return (id - keyColumnCount - 1) / 2 + keyColumnCount;
    }

    void ValidateModificationType(ERowModificationType modificationType) const
    {
        if (modificationType != ERowModificationType::Write && modificationType != ERowModificationType::Delete) {
            THROW_ERROR_EXCEPTION(NTableClient::EErrorCode::SchemaViolation,
                "Unknown modification type with raw value %v",
                ToUnderlying(modificationType));
        }
    }

    void ValidateFlags(TUnversionedValue flags, const NTableClient::TColumnSchema& columnSchema) const
    {
        if (flags.Type == EValueType::Null) {
            return;
        }
        YT_ASSERT(flags.Type == EValueType::Uint64);
        if (flags.Data.Uint64 > ToUnderlying(MaxValidUnversionedUpdateDataFlags)) {
            THROW_ERROR_EXCEPTION(NTableClient::EErrorCode::SchemaViolation,
                "Flags column %v has value %v which exceeds its maximum value %v",
                columnSchema.GetDiagnosticNameString(),
                flags.Data.Uint64,
                ToUnderlying(MaxValidUnversionedUpdateDataFlags));
        }
    }

    void ValidateValueColumns(TUnversionedRow row, int keyColumnCount, bool isKey) const
    {
        if (isKey) {
            for (int index = keyColumnCount + 1; index < static_cast<int>(row.GetCount()); ++index) {
                if (row[index].Type != EValueType::Null) {
                    THROW_ERROR_EXCEPTION(NTableClient::EErrorCode::SchemaViolation,
                        "Column %v must be %Qlv when modification type is \"delete\"",
                        Schema_->Columns()[index].GetDiagnosticNameString(),
                        EValueType::Null);
                }
            }
        } else {
            for (int index = keyColumnCount + 1; index < static_cast<int>(row.GetCount()); index += 2) {
                // NB. All validation is done in ReorderAndValidateRows so here we safely
                // assume these conditions to be true.
                YT_ASSERT(row[index].Id == index);
                YT_ASSERT(index + 1 < static_cast<int>(row.GetCount()));
                YT_ASSERT(row[index + 1].Id == row[index].Id + 1);

                const auto& value = row[index];
                const auto& flags = row[index + 1];
                int originalId = ToOriginalId(value.Id, keyColumnCount);

                ValidateFlags(flags, Schema_->Columns()[index + 1]);

                bool isMissing = Any(FlagsFromValue(flags) & EUnversionedUpdateDataFlags::Missing);

                const auto& columnSchema = PhysicalSchema_->Columns()[originalId];
                if (columnSchema.Required()) {
                    if (isMissing) {
                        THROW_ERROR_EXCEPTION(NTableClient::EErrorCode::SchemaViolation,
                            "Flags for required column %v cannot have %Qlv bit set",
                            columnSchema.GetDiagnosticNameString(),
                            EUnversionedUpdateDataFlags::Missing);
                    }
                    if (value.Type == EValueType::Null) {
                        THROW_ERROR_EXCEPTION(NTableClient::EErrorCode::SchemaViolation,
                            "Required column %v cannot have %Qlv value",
                            columnSchema.GetDiagnosticNameString(),
                            value.Type);
                    }
                }
            }
        }
    }

    TVersionedRow MakeVersionedRow(const TUnversionedRow row) override
    {
        if (!row) {
            return TVersionedRow();
        }

        int keyColumnCount = PhysicalSchema_->GetKeyColumnCount();

        for (int index = 0; index < keyColumnCount; ++index) {
            YT_ASSERT(row[index].Id == index);
        }

        YT_ASSERT(row[keyColumnCount].Id == keyColumnCount);

        auto modificationType = ERowModificationType(row[keyColumnCount].Data.Int64);
        ValidateModificationType(modificationType);
        ValidateValueColumns(row, keyColumnCount, modificationType == ERowModificationType::Delete);

        switch (modificationType) {
            case ERowModificationType::Write: {
                int valueColumnCount = 0;

                for (int index = keyColumnCount + 1; index < static_cast<int>(row.GetCount()); index += 2) {
                    auto flags = FlagsFromValue(row[index + 1]);
                    if (None(flags & EUnversionedUpdateDataFlags::Missing)) {
                        ++valueColumnCount;
                    }
                }

                auto versionedRow = TMutableVersionedRow::Allocate(
                    RowBuffer_->GetPool(),
                    keyColumnCount,
                    valueColumnCount,
                    1,
                    0);

                ::memcpy(versionedRow.BeginKeys(), row.Begin(), sizeof(TUnversionedValue) * keyColumnCount);

                auto* currentValue = versionedRow.BeginValues();
                for (int index = keyColumnCount + 1; index < static_cast<int>(row.GetCount()); index += 2) {
                    auto flags = FlagsFromValue(row[index + 1]);

                    if (Any(flags & EUnversionedUpdateDataFlags::Missing)) {
                        continue;
                    }

                    // NB: Any timestamp works here. The reader will replace it with the correct one.
                    *currentValue = MakeVersionedValue(row[index], MinTimestamp);
                    currentValue->Id = ToOriginalId(currentValue->Id, keyColumnCount);
                    if (Any(flags & EUnversionedUpdateDataFlags::Aggregate)) {
                        currentValue->Flags |= EValueFlags::Aggregate;
                    }
                    ++currentValue;
                }

                versionedRow.WriteTimestamps()[0] = MinTimestamp;
                return versionedRow;
            }

            case ERowModificationType::Delete: {
                auto versionedRow = TMutableVersionedRow::Allocate(
                    RowBuffer_->GetPool(),
                    keyColumnCount,
                    0,
                    0,
                    1);

                ::memcpy(versionedRow.BeginKeys(), row.Begin(), sizeof(TUnversionedValue) * keyColumnCount);

                versionedRow.DeleteTimestamps()[0] = MinTimestamp;

                return versionedRow;
            }

            default:
                YT_ABORT();
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TLatestTimestampMultiChunkWriterTag
{ };

class TLatestTimestampMultiChunkWriter
    : public TVersionedSchemalessMultiChunkWriterBase<TLatestTimestampMultiChunkWriterTag>
{
public:
    TLatestTimestampMultiChunkWriter(
        TTableWriterConfigPtr config,
        TTableWriterOptionsPtr options,
        NNative::IClientPtr client,
        std::string localHostName,
        TCellTag cellTag,
        TTransactionId transactionId,
        TMasterTableSchemaId schemaId,
        TChunkListId parentChunkListId,
        std::function<IVersionedChunkWriterPtr(IChunkWriterPtr)> createChunkWriter,
        TNameTablePtr nameTable,
        TTableSchemaPtr schema,
        TLegacyOwningKey lastKey,
        TTrafficMeterPtr trafficMeter,
        IThroughputThrottlerPtr throttler,
        IBlockCachePtr blockCache,
        TCallback<void(TKey, TKey)> boundaryKeysProcessor,
        TUnderlyingChunkWriterFactory underlyingChunkWriterFactory)
        : TVersionedSchemalessMultiChunkWriterBase<TLatestTimestampMultiChunkWriterTag>(
            std::move(config),
            std::move(options),
            std::move(client),
            std::move(localHostName),
            cellTag,
            transactionId,
            schemaId,
            parentChunkListId,
            std::move(createChunkWriter),
            std::move(nameTable),
            ToLatestTimestampSchema(schema),
            schema,
            std::move(lastKey),
            std::move(trafficMeter),
            std::move(throttler),
            std::move(blockCache),
            std::move(boundaryKeysProcessor),
            std::move(underlyingChunkWriterFactory))
    { }

private:
    TVersionedRow MakeVersionedRow(const TUnversionedRow row) override
    {
        if (!row) {
            return TVersionedRow();
        }

        int keyColumnCount = PhysicalSchema_->GetKeyColumnCount();
        int valueColumnCount = PhysicalSchema_->GetValueColumnCount();
        int columnCount = PhysicalSchema_->GetColumnCount();

        YT_VERIFY(static_cast<int>(row.GetCount()) == keyColumnCount + valueColumnCount * 2);

        std::vector<TTimestamp> writeTimestamps(valueColumnCount);
        for (int columnIndex = columnCount; columnIndex < columnCount + valueColumnCount; ++columnIndex) {
            const auto& timestampColumn = row[columnIndex];
            writeTimestamps[columnIndex - columnCount] = timestampColumn.Type == EValueType::Null
                ? MinTimestamp
                : NTransactionClient::TTimestamp(timestampColumn.Data.Uint64);
        }

        SortUnique(writeTimestamps, std::greater<TTimestamp>());

        auto versionedRow = TMutableVersionedRow::Allocate(
            RowBuffer_->GetPool(),
            keyColumnCount,
            valueColumnCount,
            writeTimestamps.size(),
            /*deleteTimestampCount*/ 0);

        ::memcpy(versionedRow.BeginKeys(), row.Begin(), sizeof(TUnversionedValue) * keyColumnCount);

        auto* currentValue = versionedRow.BeginValues();
        for (int columnIndex = keyColumnCount; columnIndex < columnCount; ++columnIndex, ++currentValue) {
            const auto& timestampColumn = row[columnIndex + valueColumnCount];
            *currentValue = MakeVersionedValue(row[columnIndex], timestampColumn.Type == EValueType::Null
                ? MinTimestamp
                : NTransactionClient::TTimestamp(timestampColumn.Data.Uint64));
        }

        std::copy(writeTimestamps.begin(), writeTimestamps.end(), versionedRow.BeginWriteTimestamps());

        return versionedRow;
    }
};

////////////////////////////////////////////////////////////////////////////////

ISchemalessMultiChunkWriterPtr CreateSchemalessMultiChunkWriter(
    TTableWriterConfigPtr config,
    TTableWriterOptionsPtr options,
    TNameTablePtr nameTable,
    TTableSchemaPtr schema,
    TLegacyOwningKey lastKey,
    NNative::IClientPtr client,
    std::string localHostName,
    TCellTag cellTag,
    TTransactionId transactionId,
    TMasterTableSchemaId schemaId,
    const std::optional<NChunkClient::TDataSink>& dataSink,
    IChunkWriter::TWriteBlocksOptions writeBlocksOptions,
    TChunkListId parentChunkListId,
    const TChunkTimestamps& chunkTimestamps,
    TTrafficMeterPtr trafficMeter,
    IThroughputThrottlerPtr throttler,
    IBlockCachePtr blockCache,
    TCallback<void(TKey, TKey)> boundaryKeysProcessor,
    TUnderlyingChunkWriterFactory underlyingChunkWriterFactory)
{
    auto createSuitableSchemalessMultiChunkWriter = [&] <class TWriter> (auto createChunkWriter) {
        return New<TWriter>(
            std::move(config),
            std::move(options),
            std::move(client),
            std::move(localHostName),
            cellTag,
            transactionId,
            schemaId,
            parentChunkListId,
            std::move(createChunkWriter),
            std::move(nameTable),
            std::move(schema),
            std::move(lastKey),
            std::move(trafficMeter),
            std::move(throttler),
            std::move(blockCache),
            std::move(boundaryKeysProcessor),
            std::move(underlyingChunkWriterFactory));
    };

    switch (options->VersionedWriteOptions.WriteMode) {
        case EVersionedIOMode::Default:
            break;

        case EVersionedIOMode::LatestTimestamp: {
            return createSuitableSchemalessMultiChunkWriter.template operator()<TLatestTimestampMultiChunkWriter>(
                [=] (IChunkWriterPtr underlyingWriter) {
                    return CreateVersionedChunkWriter(
                        config,
                        options,
                        schema,
                        std::move(underlyingWriter),
                        writeBlocksOptions,
                        dataSink,
                        blockCache);
                });
        }

        default:
            THROW_ERROR_EXCEPTION("Versioned table write mode %Qlv is not supported by chunk writer",
                options->VersionedWriteOptions.WriteMode);
    }

    switch (options->SchemaModification) {
        case ETableSchemaModification::None: {
            return createSuitableSchemalessMultiChunkWriter.template operator()<TSchemalessMultiChunkWriter>(
                [=] (IChunkWriterPtr underlyingWriter) {
                    return CreateSchemalessChunkWriter(
                        config,
                        options,
                        schema,
                        /*nameTable*/ nullptr,
                        underlyingWriter,
                        writeBlocksOptions,
                        dataSink,
                        chunkTimestamps,
                        blockCache);
                });
        }

        case ETableSchemaModification::UnversionedUpdate: {
            return createSuitableSchemalessMultiChunkWriter.template operator()<TUnversionedUpdateMultiChunkWriter>(
                [=] (IChunkWriterPtr underlyingWriter) {
                    return CreateVersionedChunkWriter(
                        config,
                        options,
                        schema,
                        std::move(underlyingWriter),
                        writeBlocksOptions,
                        dataSink,
                        blockCache);
                });
        }

        default:
            YT_ABORT();
    }
}

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

TTableSchemaPtr GetChunkSchema(
    const TRichYPath& richPath,
    const TTableUploadOptions& options)
{
    auto chunkSchema = options.TableSchema.Get();

    bool tableUniqueKeys = chunkSchema->IsUniqueKeys();
    auto chunkUniqueKeys = richPath.GetChunkUniqueKeys();
    if (chunkUniqueKeys) {
        if (!*chunkUniqueKeys && tableUniqueKeys) {
            THROW_ERROR_EXCEPTION(NTableClient::EErrorCode::SchemaViolation,
                "Table schema forces keys to be unique while chunk schema does not");
        }

        chunkSchema = chunkSchema->SetUniqueKeys(*chunkUniqueKeys);
    }

    auto chunkSortColumns = richPath.GetChunkSortColumns();
    if (chunkSortColumns) {
        auto tableSchemaSortColumns = chunkSchema->GetSortColumns();
        if (chunkSortColumns->size() < tableSchemaSortColumns.size()) {
            THROW_ERROR_EXCEPTION(NTableClient::EErrorCode::SchemaViolation,
                "Chunk sort columns list is shorter than table schema sort columns")
                .With("chunk_sort_columns_count", chunkSortColumns->size())
                .With("table_sort_column_count", tableSchemaSortColumns.size());
        }

        if (tableUniqueKeys && !tableSchemaSortColumns.empty()) {
            THROW_ERROR_EXCEPTION(NTableClient::EErrorCode::SchemaViolation,
                "Chunk sort columns cannot be set when table is sorted with unique keys");
        }

        for (int columnIndex = 0; columnIndex < std::ssize(tableSchemaSortColumns); ++columnIndex) {
            if ((*chunkSortColumns)[columnIndex] != tableSchemaSortColumns[columnIndex]) {
                THROW_ERROR_EXCEPTION(
                    NTableClient::EErrorCode::IncompatibleKeyColumns,
                    "Incompatible sort columns: chunk sort columns %v, table sort columns %v",
                    chunkSortColumns,
                    tableSchemaSortColumns);
            }
        }

        chunkSchema = chunkSchema->ToSorted(*chunkSortColumns);
    }

    if (chunkSchema->IsUniqueKeys() && !chunkSchema->IsSorted()) {
        THROW_ERROR_EXCEPTION(
            NTableClient::EErrorCode::InvalidSchemaValue,
            "Non-sorted schema cannot have unique keys requirement");
    }

    return chunkSchema;
}

void PatchWriterConfigs(
    const TTableWriterOptionsPtr& options,
    const TTableWriterConfigPtr& writerConfig,
    const IAttributeDictionary& attributes,
    const TTableUploadOptions& tableUploadOptions,
    const TTableSchemaPtr& chunkSchema,
    const TTableSchemaPtr& tableSchema,
    const NLogging::TLogger& Logger)
{
    options->ReplicationFactor = attributes.Get<int>("replication_factor");
    options->MediumName = attributes.Get<std::string>("primary_medium");
    options->CompressionCodec = tableUploadOptions.CompressionCodec;
    options->ErasureCodec = tableUploadOptions.ErasureCodec;
    options->EnableStripedErasure = tableUploadOptions.EnableStripedErasure;
    options->Account = attributes.Get<std::string>("account");
    options->ChunksVital = attributes.Get<bool>("vital");
    options->EnableSkynetSharing = attributes.Get<bool>("enable_skynet_sharing", false);

    // Table's schema is never stricter than chunk's schema.
    options->ValidateSorted = chunkSchema->IsSorted();
    options->ValidateUniqueKeys = chunkSchema->IsUniqueKeys();

    options->OptimizeFor = tableUploadOptions.OptimizeFor;
    options->ChunkFormat = tableUploadOptions.ChunkFormat;
    options->EvaluateComputedColumns = tableUploadOptions.TableSchema->HasMaterializedComputedColumns();
    options->TableSchema = tableSchema;
    options->VersionedWriteOptions = tableUploadOptions.VersionedWriteOptions;

    auto chunkWriterConfig = attributes.FindYson("chunk_writer");
    if (chunkWriterConfig) {
        ReconfigureYsonStruct(writerConfig, chunkWriterConfig);
    }

    YT_TLOG_DEBUG("Table upload options generated, table writer options and config patched")
        .With("Account", options->Account)
        .With("CompressionCodec", options->CompressionCodec)
        .With("ErasureCodec", options->ErasureCodec)
        .With("EnableStripedErasure", options->EnableStripedErasure)
        .With("EnableSkynetSharing", options->EnableSkynetSharing);
}


////////////////////////////////////////////////////////////////////////////////

INodePtr GetTableAttributes(
    const NNative::IClientPtr& client,
    const TRichYPath& path,
    TCellTag externalCellTag,
    const NYPath::TYPath& objectIdPath,
    const TUserObject& userObject)
{
    auto proxy = CreateObjectServiceReadProxy(
        client,
        EMasterChannelKind::Follower,
        externalCellTag);

    static const auto AttributeKeys = [] {
        return ConcatVectors(
            GetTableUploadOptionsAttributeKeys(),
            std::vector<std::string>{
                "account",
                "chunk_writer",
                "primary_medium",
                "replication_factor",
                "row_count",
                "schema",
                "vital",
                "enable_skynet_sharing"
            });
    } ();

    auto req = TCypressYPathProxy::Get(objectIdPath);
    AddCellTagToSyncWith(req, userObject.ObjectId);
    NCypressClient::SetTransactionId(req, userObject.ExternalTransactionId);
    // TODO(danilalexeev): Figure out why request ignores the Sequoia resolve.
    NCypressClient::SetAllowResolveFromSequoiaObject(req, true);
    ToProto(req->mutable_attributes()->mutable_keys(), AttributeKeys);

    auto rspOrError = WaitFor(proxy.Execute(req));
    THROW_ERROR_EXCEPTION_IF_FAILED(
        rspOrError,
        "Error requesting extended attributes of table %v",
        path);

    const auto& rsp = rspOrError.Value();
    return ConvertToNode(TYsonString(rsp->value()));
}

std::tuple<TMasterTableSchemaId, TTransactionId> BeginTableUpload(
    const NNative::IClientPtr& client,
    const TRichYPath path,
    TCellTag nativeCellTag,
    NYPath::TYPath objectIdPath,
    TTransactionId transactionId,
    const TTableUploadOptions& tableUploadOptions,
    const TTableSchemaPtr& chunkSchema,
    const NLogging::TLogger& Logger,
    bool setUploadTxTimeout)
{
    auto proxy = NObjectClient::CreateObjectServiceWriteProxy(client, nativeCellTag);
    auto batchReq = proxy.ExecuteBatch();

    {
        auto req = TTableYPathProxy::BeginUpload(objectIdPath);
        ToProto(req->mutable_table_schema(), tableUploadOptions.TableSchema.Get());
        // Only time this can be true is when RichPath_ has extra chunk sort columns.
        if (chunkSchema != tableUploadOptions.TableSchema.Get()) {
            auto checkResult = CheckTableSchemaCompatibility(
                *chunkSchema,
                *tableUploadOptions.TableSchema.Get(),
                TTableSchemaCompatibilityOptions{
                    .TypeCompatibilityOptions = {
                        .AllowStructFieldRenaming = false,
                        .AllowStructFieldRemoval = false,
                        .IgnoreUnknownRemovedFieldNames = false,
                    },
                    .AllowTimestampColumns =
                        tableUploadOptions.VersionedWriteOptions.WriteMode == EVersionedIOMode::LatestTimestamp,
                });

            if (!checkResult.second.IsOK()) {
                YT_TLOG_FATAL("Chunk schema is incompatible with a table schema")
                    .With("ChunkSchema", *chunkSchema)
                    .With("TableSchema", *tableUploadOptions.TableSchema.Get())
                    .With(checkResult.second);
            }
            ToProto(req->mutable_chunk_schema(), chunkSchema);
        }
        req->set_schema_mode(ToProto(tableUploadOptions.SchemaMode));
        req->set_optimize_for(ToProto(tableUploadOptions.OptimizeFor));
        req->set_update_mode(ToProto(tableUploadOptions.UpdateMode));
        req->set_lock_mode(ToProto(tableUploadOptions.LockMode));
        req->set_upload_transaction_title(Format("Upload to %v", path));
        if (setUploadTxTimeout) {
            req->set_upload_transaction_timeout(ToProto(client->GetNativeConnection()->GetConfig()->UploadTransactionTimeout));
        }
        NCypressClient::SetTransactionId(req, transactionId);
        GenerateMutationId(req);
        batchReq->AddRequest(req, "begin_upload");
    }

    auto batchRspOrError = WaitFor(batchReq->Invoke());
    THROW_ERROR_EXCEPTION_IF_FAILED(
        GetCumulativeError(batchRspOrError),
        "Error starting upload to table %v",
        path);
    const auto& batchRsp = batchRspOrError.Value();

    auto rsp = batchRsp->GetResponse<TTableYPathProxy::TRspBeginUpload>("begin_upload").Value();
    auto uploadTransactionId = FromProto<TTransactionId>(rsp->upload_transaction_id());
    auto chunkSchemaId = FromProto<TMasterTableSchemaId>(rsp->upload_chunk_schema_id());

    YT_TLOG_DEBUG("Table upload started")
        .With("UploadTransactionId", uploadTransactionId);

    return std::tuple(chunkSchemaId, uploadTransactionId);
}

////////////////////////////////////////////////////////////////////////////////

std::tuple<TLegacyOwningKey, TChunkListId, int> GetTableUploadParams(
    const NNative::IClientPtr& client,
    const TRichYPath path,
    TCellTag externalCellTag,
    NYPath::TYPath objectIdPath,
    TTransactionId uploadTxId,
    const TTableUploadOptions& tableUploadOptions,
    const NLogging::TLogger& Logger)
{
    TLegacyOwningKey writerLastKey;
    TChunkListId chunkListId;
    int maxColumnCount;

    YT_TLOG_DEBUG("Requesting table upload parameters");

    auto proxy = CreateObjectServiceReadProxy(
        client,
        EMasterChannelKind::Follower,
        externalCellTag);

    auto req =  TTableYPathProxy::GetUploadParams(objectIdPath);
    req->set_fetch_last_key(
        tableUploadOptions.UpdateMode == EUpdateMode::Append &&
        tableUploadOptions.TableSchema->IsSorted());
    SetTransactionId(req, uploadTxId);

    auto rspOrError = WaitFor(proxy.Execute(req));
    THROW_ERROR_EXCEPTION_IF_FAILED(
        rspOrError,
        "Error requesting upload parameters for table %v",
        path);

    const auto& rsp = rspOrError.Value();
    chunkListId = FromProto<TChunkListId>(rsp->chunk_list_id());
    if (auto lastKey = FromProto<TLegacyOwningKey>(rsp->last_key())) {
        writerLastKey = TLegacyOwningKey(lastKey.FirstNElements(tableUploadOptions.TableSchema->GetKeyColumnCount()));
    }

    maxColumnCount = rsp->max_heavy_columns();

    YT_TLOG_DEBUG("Table upload parameters received")
        .With("ChunkListId", chunkListId)
        .With("HasLastKey", static_cast<bool>(writerLastKey))
        .With("MaxHeavyColumns", maxColumnCount);

    return std::tuple(std::move(writerLastKey), chunkListId, maxColumnCount);
}

////////////////////////////////////////////////////////////////////////////////

void EndTableUpload(
    const NNative::IClientPtr& client,
    const TRichYPath& path,
    TCellTag nativeCellTag,
    TYPath objectIdPath,
    TTransactionId transactionId,
    const TTableUploadOptions& tableUploadOptions,
    NChunkClient::NProto::TDataStatistics dataStatistics)
{
    auto proxy = CreateObjectServiceWriteProxy(
        client,
        nativeCellTag);
    auto batchReq = proxy.ExecuteBatch();

    {
        auto req = TTableYPathProxy::EndUpload(objectIdPath);
        *req->mutable_statistics() = dataStatistics;
        if (tableUploadOptions.ChunkFormat) {
            req->set_chunk_format(ToProto(*tableUploadOptions.ChunkFormat));
        }
        req->set_compression_codec(ToProto(tableUploadOptions.CompressionCodec));
        req->set_erasure_codec(ToProto(tableUploadOptions.ErasureCodec));
        req->set_optimize_for(ToProto(tableUploadOptions.OptimizeFor));

        if (tableUploadOptions.SecurityTags) {
            ToProto(req->mutable_security_tags()->mutable_items(), *tableUploadOptions.SecurityTags);
        }

        SetTransactionId(req, transactionId);
        GenerateMutationId(req);
        batchReq->AddRequest(req, "end_upload");
    }

    auto batchRspOrError = WaitFor(batchReq->Invoke());
    THROW_ERROR_EXCEPTION_IF_FAILED(
        GetCumulativeError(batchRspOrError),
        "Error finishing upload to table %v",
        path);
}

} // namespace NDetail

////////////////////////////////////////////////////////////////////////////////

class TSchemalessTableWriter
    : public IUnversionedWriter
    , public TTransactionListener
{
public:
    TSchemalessTableWriter(
        TTableWriterConfigPtr config,
        TTableWriterOptionsPtr options,
        const TRichYPath& richPath,
        TNameTablePtr nameTable,
        NNative::IClientPtr client,
        std::string localHostName,
        ITransactionPtr transaction,
        IThroughputThrottlerPtr throttler,
        IBlockCachePtr blockCache,
        IChunkWriter::TWriteBlocksOptions writeBlocksOptions)
        : Config_(std::move(config))
        , Options_(std::move(options))
        , RichPath_(richPath)
        , NameTable_(std::move(nameTable))
        , LocalHostName_(std::move(localHostName))
        , Client_(std::move(client))
        , Transaction_(std::move(transaction))
        , TransactionId_(Transaction_ ? Transaction_->GetId() : NullTransactionId)
        , Throttler_(std::move(throttler))
        , BlockCache_(std::move(blockCache))
        , WriteBlocksOptions_(std::move(writeBlocksOptions))
        , Logger(TableClientLogger()
            .WithTag("Path", richPath.GetPath())
            .WithTag("TransactionId", TransactionId_))
    {
        if (Transaction_) {
            StartListenTransaction(Transaction_);
        }
    }

    TFuture<void> Open()
    {
        return BIND(&TSchemalessTableWriter::DoOpen, MakeStrong(this))
            .AsyncVia(NChunkClient::TDispatcher::Get()->GetWriterInvoker())
            .Run();
    }

    bool Write(TRange<TUnversionedRow> rows) override
    {
        if (IsAborted()) {
            return false;
        }
        return UnderlyingWriter_->Write(rows);
    }

    TFuture<void> GetReadyEvent() override
    {
        if (IsAborted()) {
            return MakeFuture(GetAbortError());
        }
        return UnderlyingWriter_->GetReadyEvent();
    }

    TFuture<void> Close() override
    {
        return BIND(&TSchemalessTableWriter::DoClose, MakeStrong(this))
            .AsyncVia(NChunkClient::TDispatcher::Get()->GetWriterInvoker())
            .Run();
    }

    const TNameTablePtr& GetNameTable() const override
    {
        return NameTable_;
    }

    const TTableSchemaPtr& GetSchema() const override
    {
        return TableUploadOptions_.TableSchema.Get();
    }

    std::optional<TRowsDigest> GetDigest() const override
    {
        return std::nullopt;
    }

private:
    const TTableWriterConfigPtr Config_;
    const TTableWriterOptionsPtr Options_;
    const TRichYPath RichPath_;
    const TNameTablePtr NameTable_;
    const std::string LocalHostName_;
    const NNative::IClientPtr Client_;
    const ITransactionPtr Transaction_;
    const TTransactionId TransactionId_;
    const IThroughputThrottlerPtr Throttler_;
    const IBlockCachePtr BlockCache_;
    const IChunkWriter::TWriteBlocksOptions WriteBlocksOptions_;

    const NLogging::TLogger Logger;

    TObjectId ObjectId_;
    TTableUploadOptions TableUploadOptions_;
    ITransactionPtr UploadTransaction_;
    ISchemalessMultiChunkWriterPtr UnderlyingWriter_;

    TTableSchemaPtr GetChunkSchema() const
    {
        return NDetail::GetChunkSchema(RichPath_, TableUploadOptions_);
    }

    void DoOpen()
    {
        auto writerConfig = CloneYsonStruct(Config_);
        writerConfig->WorkloadDescriptor.Annotations.push_back(Format("TablePath: %v", RichPath_.GetPath()));

        const auto& path = RichPath_.GetPath();

        TUserObject userObject(path);

        GetUserObjectBasicAttributes(
            Client_,
            {&userObject},
            TransactionId_,
            Logger,
            EPermission::Write);

        if (userObject.Type != EObjectType::Table) {
            THROW_ERROR_EXCEPTION("Invalid type of %v: expected %Qlv, actual %Qlv",
                path,
                EObjectType::Table,
                userObject.Type);
        }

        ObjectId_ = userObject.ObjectId;
        auto nativeCellTag = CellTagFromId(ObjectId_);
        auto externalCellTag = userObject.ExternalCellTag;
        auto objectIdPath = FromObjectId(ObjectId_);

        TTableSchemaPtr chunkSchema;

        {
            YT_TLOG_DEBUG("Requesting extended table attributes");

            auto node = NDetail::GetTableAttributes(
                Client_,
                path,
                externalCellTag,
                objectIdPath,
                userObject);

            const auto& attributes = node->Attributes();

            if (attributes.Get<bool>("dynamic")) {
                THROW_ERROR_EXCEPTION("\"write_table\" API is not supported for dynamic tables; use \"insert_rows\" instead");
            }

            TableUploadOptions_ = GetTableUploadOptions(
                RichPath_,
                attributes,
                attributes.Get<TTableSchemaPtr>("schema"),
                attributes.Get<i64>("row_count"));

            chunkSchema = GetChunkSchema();

            NDetail::PatchWriterConfigs(
                Options_,
                writerConfig,
                attributes,
                TableUploadOptions_,
                chunkSchema,
                GetSchema(),
                Logger);
        }

        auto [chunkSchemaId, uploadTransactionId] = NDetail::BeginTableUpload(
            Client_,
            path,
            nativeCellTag,
            objectIdPath,
            Transaction_ ? Transaction_->GetId() : NullTransactionId,
            TableUploadOptions_,
            chunkSchema,
            Logger,
            /*setUploadTxTimeout*/ true);

        TTransactionAttachOptions attachOptions = {};
        attachOptions.AutoAbort = true;
        attachOptions.PingPeriod = Client_->GetNativeConnection()->GetConfig()->UploadTransactionPingPeriod,
        UploadTransaction_ = Client_->AttachTransaction(uploadTransactionId, attachOptions);

        StartListenTransaction(
            UploadTransaction_,
            TError(NYT::EErrorCode::Canceled, "Upload transaction aborted"));

        TLegacyOwningKey writerLastKey;
        TChunkListId chunkListId;

        std::tie(writerLastKey, chunkListId, Options_->MaxHeavyColumns)
            = NDetail::GetTableUploadParams(
                Client_,
                path,
                externalCellTag,
                objectIdPath,
                UploadTransaction_->GetId(),
                TableUploadOptions_,
                Logger);

        auto timestamp = WaitFor(Client_->GetNativeConnection()->GetTimestampProvider()->GenerateTimestamps())
            .ValueOrThrow();

        NChunkClient::TDataSink dataSink;
        dataSink.SetPath(userObject.GetPath());
        dataSink.SetObjectId(userObject.ObjectId);
        dataSink.SetAccount(Options_->Account);

        UnderlyingWriter_ = CreateSchemalessMultiChunkWriter(
            writerConfig,
            Options_,
            NameTable_,
            chunkSchema,
            writerLastKey,
            Client_,
            LocalHostName_,
            externalCellTag,
            UploadTransaction_->GetId(),
            chunkSchemaId,
            dataSink,
            WriteBlocksOptions_,
            chunkListId,
            TChunkTimestamps{timestamp, timestamp},
            /*trafficMeter*/ nullptr,
            Throttler_,
            BlockCache_);

        YT_TLOG_DEBUG("Table opened");
    }

    void DoClose()
    {
        const auto& path = RichPath_.GetPath();
        auto nativeCellTag = CellTagFromId(ObjectId_);
        auto objectIdPath = FromObjectId(ObjectId_);

        YT_TLOG_DEBUG("Closing table");

        auto underlyingWriterCloseError = WaitFor(UnderlyingWriter_->Close());

        StopListenTransaction(UploadTransaction_);

        if (!underlyingWriterCloseError.IsOK()) {
            YT_VERIFY(UploadTransaction_); // Shouldn't be closing an unopened writer.
            Y_UNUSED(WaitFor(UploadTransaction_->Abort()));
            THROW_ERROR_EXCEPTION("Error closing chunk writer")
                .With(underlyingWriterCloseError);
        }

        NDetail::EndTableUpload(
            Client_,
            path,
            nativeCellTag,
            objectIdPath,
            UploadTransaction_ ? UploadTransaction_->GetId() : NullTransactionId,
            TableUploadOptions_,
            UnderlyingWriter_->GetDataStatistics());

        UploadTransaction_->Detach();

        // Log all statistics.
        YT_TLOG_DEBUG("Writer data statistics")
            .With("DataStatistics", UnderlyingWriter_->GetDataStatistics());
        YT_TLOG_DEBUG("Writer compression codec statistics")
            .With("CodecStatistics", UnderlyingWriter_->GetCompressionStatistics());

        YT_TLOG_DEBUG("Table closed");
    }
};

////////////////////////////////////////////////////////////////////////////////

TFuture<IUnversionedWriterPtr> CreateSchemalessTableWriter(
    TTableWriterConfigPtr config,
    TTableWriterOptionsPtr options,
    const TRichYPath& richPath,
    TNameTablePtr nameTable,
    NNative::IClientPtr client,
    std::string localHostName,
    ITransactionPtr transaction,
    IChunkWriter::TWriteBlocksOptions writeBlocksOptions,
    IThroughputThrottlerPtr throttler,
    IBlockCachePtr blockCache)
{
    if (blockCache->GetSupportedBlockTypes() != EBlockType::None) {
        // It is hard to support both reordering and uncompressed block caching
        // since block becomes cached significantly before we know the final permutation.
        // Supporting reordering for compressed block cache is not hard
        // to implement, but is not done for now.
        config->EnableBlockReordering = false;
    }

    auto writer = New<TSchemalessTableWriter>(
        std::move(config),
        std::move(options),
        richPath,
        std::move(nameTable),
        std::move(client),
        std::move(localHostName),
        std::move(transaction),
        std::move(throttler),
        std::move(blockCache),
        std::move(writeBlocksOptions));
    return writer->Open()
        .Apply(BIND([=] () -> IUnversionedWriterPtr { return writer; }));
}

////////////////////////////////////////////////////////////////////////////////

class TSchemalessTableFragmentWriter
    : public IUnversionedTableFragmentWriter
{
public:
    TSchemalessTableFragmentWriter(
        TTableWriterConfigPtr config,
        TTableWriterOptionsPtr options,
        const TWriteFragmentCookie& cookie,
        TNameTablePtr nameTable,
        NNative::IClientPtr client,
        std::string localHostName,
        TTransactionId transactionId,
        IThroughputThrottlerPtr throttler,
        IBlockCachePtr blockCache,
        IChunkWriter::TWriteBlocksOptions writeBlocksOptions)
        : Config_(std::move(config))
        , Options_(std::move(options))
        , Cookie_(cookie)
        , NameTable_(std::move(nameTable))
        , LocalHostName_(std::move(localHostName))
        , Client_(std::move(client))
        , TransactionId_(transactionId)
        , Throttler_(std::move(throttler))
        , BlockCache_(std::move(blockCache))
        , WriteBlocksOptions_(std::move(writeBlocksOptions))
        , Logger(TableClientLogger()
            .WithTag("Path", cookie.PatchInfo.RichPath)
            .WithTag("TransactionId", TransactionId_))
    { }

    TFuture<void> Open()
    {
        return BIND(&TSchemalessTableFragmentWriter::DoOpen, MakeStrong(this))
            .AsyncVia(NChunkClient::TDispatcher::Get()->GetWriterInvoker())
            .Run();
    }

    bool Write(TRange<TUnversionedRow> rows) override
    {
        return UnderlyingWriter_->Write(rows);
    }

    TFuture<void> GetReadyEvent() override
    {
        return UnderlyingWriter_->GetReadyEvent();
    }

    TFuture<void> Close() override
    {
        return BIND(&TSchemalessTableFragmentWriter::DoClose, MakeStrong(this))
            .AsyncVia(NChunkClient::TDispatcher::Get()->GetWriterInvoker())
            .Run();
    }

    const TNameTablePtr& GetNameTable() const override
    {
        return NameTable_;
    }

    const TTableSchemaPtr& GetSchema() const override
    {
        return TableUploadOptions_.TableSchema.Get();
    }

    std::optional<TRowsDigest> GetDigest() const override
    {
        return std::nullopt;
    }

    TSignedWriteFragmentResultPtr GetWriteFragmentResult() const override
    {
        return SignedResult_;
    }

private:
    const TTableWriterConfigPtr Config_;
    const TTableWriterOptionsPtr Options_;
    const TWriteFragmentCookie Cookie_;
    const TNameTablePtr NameTable_;
    const std::string LocalHostName_;
    const NNative::IClientPtr Client_;
    const TTransactionId TransactionId_;
    const IThroughputThrottlerPtr Throttler_;
    const IBlockCachePtr BlockCache_;
    const IChunkWriter::TWriteBlocksOptions WriteBlocksOptions_;

    const NLogging::TLogger Logger;

    TTableUploadOptions TableUploadOptions_;
    ISchemalessMultiChunkWriterPtr UnderlyingWriter_;

    TWriteFragmentResult WriteResult_;
    // NB(arkady-e1ppa): There is no signature here actually, we simply
    // convert WriteResult_ to the proper type possibly to be signed
    // by rpc proxy later.
    TSignedWriteFragmentResultPtr SignedResult_;

    bool FirstRow_ = true;

    void DoOpen()
    {
        YT_TLOG_DEBUG("Opening table fragment writer");

        const auto& patchInfo = Cookie_.PatchInfo;
        auto writerConfig = CloneYsonStruct(Config_);
        writerConfig->WorkloadDescriptor.Annotations.push_back(Format("TablePath: %v", patchInfo.RichPath.GetPath()));

        {
            YT_TLOG_DEBUG("Generating table upload options from write fragment cookie");

            auto attributesPtr = IAttributeDictionary::FromMap(patchInfo.TableAttributes->AsMap());
            const auto& attributes = *attributesPtr;

            TableUploadOptions_ = GetTableUploadOptions(
                patchInfo.RichPath,
                attributes,
                attributes.Get<TTableSchemaPtr>("schema"),
                attributes.Get<i64>("row_count"));

            NDetail::PatchWriterConfigs(
                Options_,
                writerConfig,
                attributes,
                TableUploadOptions_,
                patchInfo.ChunkSchema,
                GetSchema(),
                Logger);
        }

        auto objectIdPath = FromObjectId(patchInfo.ObjectId);

        {
            YT_TLOG_DEBUG("Reading table upload parameters");

            Options_->MaxHeavyColumns = patchInfo.MaxHeavyColumns;

            // Use chunk list pool here?
            auto masterChannel = Client_->GetMasterChannelOrThrow(EMasterChannelKind::Leader, patchInfo.ExternalCellTag);
            TChunkServiceProxy proxy(masterChannel);

            auto req = proxy.CreateChunkLists();
            GenerateMutationId(req);

            ToProto(req->mutable_transaction_id(), Cookie_.MainTransactionId);
            req->set_count(1);

            auto rsp = WaitFor(req->Invoke()).ValueOrThrow();

            if (rsp->chunk_list_ids_size() == 0) {
                auto error = TError("Failed to allocate one singular chunk list");
                YT_TLOG_DEBUG("Failed to allocate one singular chunk list")
                    .With(error);
                THROW_ERROR error;
            }

            WriteResult_.SessionId = Cookie_.SessionId;
            WriteResult_.CookieId = Cookie_.CookieId;
            WriteResult_.ChunkListId = FromProto<TChunkListId>(rsp->chunk_list_ids()[0]);

            YT_TLOG_DEBUG("Table upload parameters read")
                .With("ChunkListId", WriteResult_.ChunkListId)
                .With("HasLastKey", static_cast<bool>(patchInfo.WriterLastKey))
                .With("MaxHeavyColumns", Options_->MaxHeavyColumns);
        }

        NChunkClient::TDataSink dataSink;
        dataSink.SetPath(patchInfo.RichPath.GetPath());
        dataSink.SetObjectId(patchInfo.ObjectId);
        dataSink.SetAccount(Options_->Account);

        UnderlyingWriter_ = CreateSchemalessMultiChunkWriter(
            writerConfig,
            Options_,
            NameTable_,
            patchInfo.ChunkSchema,
            patchInfo.WriterLastKey.value_or(TLegacyOwningKey{}),
            Client_,
            LocalHostName_,
            patchInfo.ExternalCellTag,
            Cookie_.MainTransactionId,
            patchInfo.ChunkSchemaId,
            dataSink,
            WriteBlocksOptions_,
            WriteResult_.ChunkListId,
            TChunkTimestamps{patchInfo.Timestamp, patchInfo.Timestamp},
            /*trafficMeter*/ nullptr,
            Throttler_,
            BlockCache_,
            BIND_NO_PROPAGATE(&TSchemalessTableFragmentWriter::ProcessBoundaryKeys, MakeWeak(this)));

        YT_TLOG_DEBUG("Opened table fragment writer");
    }

    void ProcessBoundaryKeys(TKey minKey, TKey maxKey)
    {
        if (std::exchange(FirstRow_, false)) {
            WriteResult_.MinBoundaryKey = minKey.AsOwningRow();
            WriteResult_.MaxBoundaryKey = maxKey.AsOwningRow();
            return;
        }

        const auto& comparator = Cookie_.PatchInfo.ChunkSchema->ToComparator();

        if (auto cmp = comparator.CompareKeys(TKey::FromRow(WriteResult_.MinBoundaryKey), minKey); cmp > 0) {
            WriteResult_.MinBoundaryKey = minKey.AsOwningRow();
        }

        if (auto cmp = comparator.CompareKeys(TKey::FromRow(WriteResult_.MaxBoundaryKey), maxKey); cmp < 0) {
            WriteResult_.MaxBoundaryKey = maxKey.AsOwningRow();
        }
    }

    void DoClose()
    {
        YT_TLOG_DEBUG("Closing table fragment writer");

        auto underlyingWriterCloseError = WaitFor(UnderlyingWriter_->Close());

        if (!underlyingWriterCloseError.IsOK()) {
            THROW_ERROR_EXCEPTION("Error closing underlying chunk writer")
                .With(underlyingWriterCloseError);
        }

        const auto& signatureGenerator = Client_->GetNativeConnection()->GetSignatureGenerator();
        SignedResult_ = TSignedWriteFragmentResultPtr(signatureGenerator->Sign(ConvertToYsonString(WriteResult_).ToString()));

        // Log all statistics.
        YT_TLOG_DEBUG("Writer data statistics")
            .With("DataStatistics", UnderlyingWriter_->GetDataStatistics());
        YT_TLOG_DEBUG("Writer compression codec statistics")
            .With("CodecStatistics", UnderlyingWriter_->GetCompressionStatistics());

        YT_TLOG_DEBUG("Closed table fragment writer");
    }
};

TFuture<IUnversionedTableFragmentWriterPtr> CreateSchemalessTableFragmentWriter(
    TTableWriterConfigPtr config,
    TTableWriterOptionsPtr options,
    const TWriteFragmentCookie& cookie,
    TNameTablePtr nameTable,
    NNative::IClientPtr client,
    std::string localHostName,
    TTransactionId transactionId,
    IChunkWriter::TWriteBlocksOptions writeBlocksOptions,
    IThroughputThrottlerPtr throttler,
    IBlockCachePtr blockCache)
{
    if (blockCache->GetSupportedBlockTypes() != EBlockType::None) {
        // It is hard to support both reordering and uncompressed block caching
        // since block becomes cached significantly before we know the final permutation.
        // Supporting reordering for compressed block cache is not hard
        // to implement, but is not done for now.
        config->EnableBlockReordering = false;
    }

    auto writer = New<TSchemalessTableFragmentWriter>(
        std::move(config),
        std::move(options),
        cookie,
        std::move(nameTable),
        std::move(client),
        std::move(localHostName),
        transactionId,
        std::move(throttler),
        std::move(blockCache),
        std::move(writeBlocksOptions));
    return writer->Open()
        .Apply(BIND([=] () -> IUnversionedTableFragmentWriterPtr {
            return writer;
        }));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTableClient
