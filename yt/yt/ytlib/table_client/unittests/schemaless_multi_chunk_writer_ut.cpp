#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_options.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_statistics.h>
#include <yt/yt/ytlib/chunk_client/dispatcher.h>
#include <yt/yt/ytlib/chunk_client/memory_reader.h>
#include <yt/yt/ytlib/chunk_client/memory_writer.h>

#include <yt/yt/ytlib/job_proxy/profiling_writer.h>

#include <yt/yt/ytlib/table_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/table_client/chunk_state.h>
#include <yt/yt/ytlib/table_client/columnar_chunk_meta.h>
#include <yt/yt/ytlib/table_client/config.h>
#include <yt/yt/ytlib/table_client/schemaless_chunk_reader.h>
#include <yt/yt/ytlib/table_client/schemaless_chunk_writer.h>

#include <yt/yt/client/chunk_client/data_statistics.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/table_client/columnar_statistics.h>
#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_batch.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/value_consumer.h>

#include <yt/yt/library/formats/arrow_columnar_batch.h>

#include <yt/yt/library/query/engine_api/column_evaluator.h>
#include <yt/yt/library/query/engine_api/config.h>

#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler.h>

#include <library/cpp/yt/cpu_clock/clock.h>

#include <util/generic/cast.h>

#include <algorithm>

namespace NYT::NTableClient {

////////////////////////////////////////////////////////////////////////////////

namespace {

using namespace NChunkClient;
using namespace NConcurrency;
using namespace NFormats;
using namespace NJobProxy;
using namespace NObjectClient;
using namespace NQueryClient;

using NYT::FromProto;

////////////////////////////////////////////////////////////////////////////////

struct TTestColumn
{
    std::vector<TUnversionedValue> Values;
    std::optional<std::vector<ui32>> DictionaryIndexes;
};

////////////////////////////////////////////////////////////////////////////////

void AppendTestValue(TArrowColumnStorage* storage, TUnversionedValue value, int index)
{
    if (value.Type == EValueType::Null) {
        storage->Nulls[index / 64] |= ui64{1} << (index % 64);
    }
    auto type = GetWireType(storage->Column.Type);
    if (IsStringLikeType(type)) {
        if (value.Type != EValueType::Null) {
            storage->Strings.Append(value.Data.String, value.Length);
        }
        storage->Offsets[index] = storage->Strings.Size();
    } else if (type == EValueType::Boolean) {
        if (value.Type != EValueType::Null && value.Data.Boolean) {
            storage->Values[index / 64] |= ui64{1} << (index % 64);
        }
    } else if (type != EValueType::Null) {
        storage->Values[index] = value.Type == EValueType::Null ? 0 : value.Data.Uint64;
    }
}

////////////////////////////////////////////////////////////////////////////////

IUnversionedColumnarRowBatchPtr CreateTestBatch(
    const TTableSchemaPtr& schema,
    const TNameTablePtr& nameTable,
    const std::vector<TTestColumn>& columns,
    int rowCount)
{
    std::vector<TArrowColumnStorage> storage;
    std::vector<i64> weights(rowCount, 1);
    i64 maxWeight = 0;
    for (int columnIndex = 0; columnIndex < std::ssize(columns); ++columnIndex) {
        const auto& source = columns[columnIndex];
        const auto& columnSchema = schema->Columns()[columnIndex];
        auto target = CreateArrowColumnStorage(
            columnSchema,
            nameTable->GetIdOrRegisterName(columnSchema.Name()),
            source.Values.size());
        for (int index = 0; index < std::ssize(source.Values); ++index) {
            AppendTestValue(&target, source.Values[index], index);
        }
        target.DictionaryIndices = source.DictionaryIndexes;
        for (int rowIndex = 0; rowIndex < rowCount; ++rowIndex) {
            auto index = source.DictionaryIndexes
                ? (*source.DictionaryIndexes)[rowIndex]
                : rowIndex + 1;
            auto weight = index == 0 ? 0 : GetDataWeight(source.Values[index - 1]);
            weights[rowIndex] += weight;
            maxWeight = std::max(maxWeight, weight);
        }
        storage.push_back(std::move(target));
    }
    return CreateArrowRowBatch(std::move(storage), std::move(weights), maxWeight);
}

////////////////////////////////////////////////////////////////////////////////

class TColumnarBatch
    : public IUnversionedColumnarRowBatch
{
public:
    int MaterializationCount = 0;
    bool FailColumnMaterialization = false;
    bool DuplicateColumn = false;
    bool RleEncoded = false;
    std::optional<TRowBatchDataWeights> Weights;
    mutable int WeightReadCount = 0;

    TColumnarBatch(i64 value, int id)
        : Value_(value)
    {
        Column_.Id = id;
        Column_.StartIndex = 0;
        Column_.ValueCount = 1;
        Column_.Type = TColumnSchema("value", EValueType::Int64).LogicalType();
        Column_.Values = TValueBuffer{
            .BitWidth = 64,
            .Data = TRef::FromPod(Value_),
        };
    }

    int GetRowCount() const override
    {
        return 1;
    }

    const TRowBatchDataWeights* FindDataWeights() const override
    {
        ++WeightReadCount;
        return Weights ? &*Weights : nullptr;
    }

    TSharedRange<TUnversionedRow> MaterializeRows() override
    {
        ++MaterializationCount;
        THROW_ERROR_EXCEPTION("Columnar input must not materialize rows");
    }

    TRange<const TColumn*> MaterializeColumns() override
    {
        if (FailColumnMaterialization) {
            THROW_ERROR_EXCEPTION("Test column materialization failure");
        }
        if (RleEncoded) {
            Column_.Rle = TRleEncoding{.ValueColumn = &Column_};
        }
        return TRange(ColumnPointers_.data(), DuplicateColumn ? 2 : 1);
    }

    TRange<TDictionaryId> GetRetiringDictionaryIds() const override
    {
        return {};
    }

private:
    const i64 Value_;
    TColumn Column_;
    const std::array<const TColumn*, 2> ColumnPointers_{&Column_, &Column_};
};

////////////////////////////////////////////////////////////////////////////////

class TColumnarSlice
    : public IUnversionedColumnarRowBatch
{
public:
    TColumnarSlice(IUnversionedColumnarRowBatchPtr input, int startIndex, int rowCount)
        : Input_(std::move(input))
        , RowCount_(rowCount)
    {
        for (const auto* column : Input_->MaterializeColumns()) {
            Columns_.push_back(*column);
            auto& copy = Columns_.back();
            copy.StartIndex += startIndex;
            copy.ValueCount = rowCount;
        }
        for (const auto& column : Columns_) {
            Pointers_.push_back(&column);
        }
    }

    int GetRowCount() const override
    {
        return RowCount_;
    }

    TSharedRange<TUnversionedRow> MaterializeRows() override
    {
        THROW_ERROR_EXCEPTION("Columnar input must not materialize rows");
    }

    TRange<const TColumn*> MaterializeColumns() override
    {
        return Pointers_;
    }

    TRange<TDictionaryId> GetRetiringDictionaryIds() const override
    {
        return Input_->GetRetiringDictionaryIds();
    }

private:
    const IUnversionedColumnarRowBatchPtr Input_;
    const int RowCount_;
    std::vector<TColumn> Columns_;
    std::vector<const TColumn*> Pointers_;
};

////////////////////////////////////////////////////////////////////////////////

class TMockColumnarRowBatch
    : public IUnversionedColumnarRowBatch
{
public:
    TMockColumnarRowBatch(TSharedRange<TUnversionedRow> rows, bool failMaterialization)
        : Rows_(std::move(rows))
        , FailMaterialization_(failMaterialization)
    {
        for (auto row : Rows_) {
            Values_.push_back(row[0].Data.Int64);
        }
        Column_ = TColumn{
            .Id = Rows_.Empty() ? 0 : Rows_[0][0].Id,
            .StartIndex = 0,
            .ValueCount = std::ssize(Values_),
            .Type = SimpleLogicalType(ESimpleLogicalValueType::Int64),
            .Values = TValueBuffer{
                .BitWidth = 64,
                .Data = TRef(Values_.data(), Values_.size() * sizeof(i64)),
            },
        };
    }

    int GetRowCount() const override
    {
        return Rows_.Size();
    }

    TSharedRange<TUnversionedRow> MaterializeRows() override
    {
        ++MaterializeRowsCallCount_;
        if (FailMaterialization_) {
            THROW_ERROR_EXCEPTION("Batch materialization failure");
        }
        return Rows_;
    }

    TRange<const TColumn*> MaterializeColumns() override
    {
        if (FailMaterialization_) {
            THROW_ERROR_EXCEPTION("Batch column materialization failure");
        }
        return TRange(&ColumnPointer_, 1);
    }

    TRange<TDictionaryId> GetRetiringDictionaryIds() const override
    {
        return {};
    }

    int GetMaterializeRowsCallCount() const
    {
        return MaterializeRowsCallCount_;
    }

private:
    const TSharedRange<TUnversionedRow> Rows_;
    const bool FailMaterialization_;
    int MaterializeRowsCallCount_ = 0;
    std::vector<i64> Values_;
    TColumn Column_;
    const TColumn* ColumnPointer_ = &Column_;
};

////////////////////////////////////////////////////////////////////////////////

class TSchemalessMultiChunkWriterTest
    : public ::testing::Test
{
protected:
    const TNameTablePtr NameTable_ = New<TNameTable>();
    const TTableWriterConfigPtr Config_ = New<TTableWriterConfig>();
    const TTableWriterOptionsPtr Options_ = New<TTableWriterOptions>();

    TTableSchemaPtr Schema_ = New<TTableSchema>(std::vector<TColumnSchema>{
        TColumnSchema("value", EValueType::Int64),
        TColumnSchema("text", EValueType::String),
    });
    std::vector<TMemoryWriterPtr> Sinks_;

    void SetUp() override
    {
        NameTable_->RegisterName("text");
        NameTable_->RegisterName("value");
        Config_->DesiredChunkWeight = 1;
        Options_->EvaluateComputedColumns = false;
        Options_->ComputeDigest = false;
        Options_->OptimizeFor = EOptimizeFor::Scan;
        Options_->CompressionCodec = NCompression::ECodec::Lz4;
        Options_->TableIndex = 42;
    }

    ISchemalessMultiChunkWriterPtr CreateWriter(
        TUnderlyingChunkWriterFactory factory = {},
        TLegacyOwningKey lastKey = {},
        TCallback<void(TKey, TKey)> boundaryKeysProcessor = {})
    {
        auto options = Options_;
        options->TableSchema = Schema_;
        if (!factory) {
            factory = BIND([this] () -> IChunkWriterPtr {
                auto sink = New<TMemoryWriter>(
                    MakeRandomId(EObjectType::Chunk, TCellTag(1)));
                Sinks_.push_back(sink);
                return sink;
            });
        }
        return CreateSchemalessMultiChunkWriter(
            Config_,
            options,
            NameTable_,
            Schema_,
            std::move(lastKey),
            /*client*/ nullptr,
            /*localHostName*/ {},
            TCellTag(1),
            /*transactionId*/ {},
            /*schemaId*/ {},
            /*dataSink*/ {},
            /*writeBlocksOptions*/ {},
            NullChunkListId,
            TChunkTimestamps(),
            /*trafficMeter*/ nullptr,
            GetUnlimitedThrottler(),
            GetNullBlockCache(),
            std::move(boundaryKeysProcessor),
            std::move(factory));
    }

    void WriteBatch(
        const ISchemalessMultiChunkWriterPtr& writer,
        IUnversionedColumnarRowBatchPtr batch)
    {
        auto* columnarWriter = VerifyDynamicCast<IColumnarUnversionedWriter*>(writer.Get());
        if (!columnarWriter->Write(std::move(batch))) {
            WaitFor(writer->GetReadyEvent())
                .ThrowOnError();
        }
    }

    std::vector<TUnversionedOwningRow> ReadRows(const TMemoryWriterPtr& sink)
    {
        std::vector<TUnversionedOwningRow> rows;
        auto reader = CreateReader(sink);
        while (auto batch = reader->Read()) {
            for (auto row : batch->MaterializeRows()) {
                rows.emplace_back(row);
            }
            WaitFor(reader->GetReadyEvent())
                .ThrowOnError();
        }
        return rows;
    }

    void CheckColumnarParity(
        const std::vector<TTestColumn>& columns,
        int inputRowCount,
        int startIndex,
        int rowCount,
        TTableSchemaPtr inputSchema = nullptr)
    {
        if (!inputSchema) {
            inputSchema = Schema_;
        }
        auto rowBatch = CreateTestBatch(inputSchema, NameTable_, columns, inputRowCount);
        auto rows = rowBatch->MaterializeRows();
        auto rowWriter = CreateWriter();
        auto rowSink = Sinks_.back();
        if (!rowWriter->Write(TRange(rows.Begin() + startIndex, rowCount))) {
            WaitFor(rowWriter->GetReadyEvent())
                .ThrowOnError();
        }
        WaitFor(rowWriter->Close())
            .ThrowOnError();
        auto writer = CreateWriter();
        auto columnSink = Sinks_.back();
        WriteBatch(
            writer,
            New<TColumnarSlice>(
                CreateTestBatch(inputSchema, NameTable_, columns, inputRowCount),
                startIndex,
                rowCount));
        WaitFor(writer->Close())
            .ThrowOnError();
        EXPECT_EQ(ReadRows(rowSink), ReadRows(columnSink));
        EXPECT_EQ(
            rowWriter->GetDataStatistics().data_weight(),
            writer->GetDataStatistics().data_weight());
        auto checkExtension = [&] <class TExtension> () {
            EXPECT_EQ(
                GetProtoExtension<TExtension>(
                    rowSink->GetChunkMeta()->extensions()).SerializeAsString(),
                GetProtoExtension<TExtension>(
                    columnSink->GetChunkMeta()->extensions()).SerializeAsString());
        };
        checkExtension.template operator()<NProto::TColumnarStatisticsExt>();
        checkExtension.template operator()<NProto::TSamplesExt>();

        if (Schema_->IsSorted()) {
            checkExtension.template operator()<NProto::TBoundaryKeysExt>();
            checkExtension.template operator()<NProto::TKeyColumnsExt>();
        }

        if (Config_->EnableLargeColumnarStatistics && Options_->EnableColumnarValueStatistics) {
            checkExtension.template operator()<NProto::TLargeColumnarStatisticsExt>();
        }
    }

    void WriteRow(const ISchemalessMultiChunkWriterPtr& writer, i64 value)
    {
        auto cell = MakeUnversionedInt64Value(value, NameTable_->GetId("value"));
        TUnversionedOwningRow owningRow(TRange(&cell, 1));
        TUnversionedRow row = owningRow;
        if (!writer->Write(TRange(&row, 1))) {
            WaitFor(writer->GetReadyEvent())
                .ThrowOnError();
        }
    }

    TIntrusivePtr<TMockColumnarRowBatch> CreateBatch(
        const std::vector<i64>& values,
        bool failMaterialization = false)
    {
        auto rowBuffer = New<TRowBuffer>();
        std::vector<TUnversionedRow> rows;
        for (auto value : values) {
            auto row = rowBuffer->AllocateUnversioned(1);
            row[0] = MakeUnversionedInt64Value(value, NameTable_->GetId("value"));
            rows.push_back(row);
        }
        return New<TMockColumnarRowBatch>(
            MakeSharedRange(std::move(rows), std::move(rowBuffer)),
            failMaterialization);
    }

    TTypeConversionConfigPtr CreateDisabledTypeConversionConfig()
    {
        auto config = New<TTypeConversionConfig>();
        config->EnableIntegralTypeConversion = false;
        return config;
    }

    std::vector<i64> ReadValues(TRange<TMemoryWriterPtr> sinks)
    {
        std::vector<i64> values;
        for (const auto& sink : sinks) {
            auto reader = CreateReader(sink);
            while (auto batch = reader->Read()) {
                for (auto row : batch->MaterializeRows()) {
                    values.push_back(row[0].Data.Int64);
                }
                WaitFor(reader->GetReadyEvent())
                    .ThrowOnError();
            }
        }
        return values;
    }

    ISchemalessChunkReaderPtr CreateReader(const TMemoryWriterPtr& sink)
    {
        auto state = New<TChunkState>(TChunkState{
            .BlockCache = GetNullBlockCache(),
            .TableSchema = Schema_,
        });
        return CreateSchemalessRangeChunkReader(
            CreateColumnEvaluatorCache(New<TColumnEvaluatorCacheConfig>()),
            state,
            New<TColumnarChunkMeta>(*sink->GetChunkMeta()),
            TChunkReaderConfig::GetDefault(),
            TChunkReaderOptions::GetDefault(),
            CreateMemoryReader(sink->GetChunkMeta(), sink->GetBlocks()),
            TNameTable::FromSchema(*Schema_),
            /*chunkReadOptions*/ {},
            /*sortColumns*/ {},
            /*omittedInaccessibleColumns*/ {},
            TColumnFilter(),
            TReadRange(),
            /*partitionTags*/ {},
            /*memoryManagerHolder*/ nullptr,
            /*virtualRowIndex*/ std::nullopt,
            /*interruptDescriptorKeyLength*/ 0,
            TDispatcher::Get()->GetReaderInvoker());
    }
};

TEST_F(TSchemalessMultiChunkWriterTest, RespectsMaxSegmentValueCount)
{
    Config_->DesiredChunkWeight = 1_MB;
    Config_->MaxSegmentValueCount = 2;

    auto writer = CreateWriter();
    for (int index = 0; index < 5; ++index) {
        WriteRow(writer, index);
    }
    WaitFor(writer->Close())
        .ThrowOnError();

    ASSERT_EQ(1u, Sinks_.size());
    const auto meta = GetProtoExtension<NProto::TColumnMetaExt>(Sinks_.front()->GetChunkMeta()->extensions());
    ASSERT_EQ(2, meta.columns_size());
    for (const auto& column : meta.columns()) {
        ASSERT_EQ(3, column.segments_size());
        EXPECT_EQ(2, column.segments(0).row_count());
        EXPECT_EQ(2, column.segments(1).row_count());
        EXPECT_EQ(1, column.segments(2).row_count());
    }
    EXPECT_EQ((std::vector<i64>{0, 1, 2, 3, 4}), ReadValues(Sinks_));
}

TEST_PI(
    TSchemalessMultiChunkWriterTest,
    MixedScalarAndColumnarReadback,
    ::testing::Bool())
{
    auto queue = New<TActionQueue>("ColumnarReadbackTest");
    WaitFor(BIND([this] {
        auto writer = CreateWriter();
        auto batch = CreateBatch({1, 2});
        if (GetParam()) {
            TWritingValueConsumer consumer(writer, CreateDisabledTypeConversionConfig());
            consumer.OnBeginRow();
            consumer.OnValue(MakeUnversionedInt64Value(0, NameTable_->GetId("value")));
            consumer.OnEndRow();
            consumer.Write(batch);
            consumer.OnBeginRow();
            consumer.OnValue(MakeUnversionedInt64Value(3, NameTable_->GetId("value")));
            consumer.OnEndRow();
            WaitFor(consumer.Flush())
                .ThrowOnError();
        } else {
            WriteRow(writer, 0);
            auto* columnarWriter = VerifyDynamicCast<IColumnarUnversionedWriter*>(writer.Get());
            if (!columnarWriter->Write(batch)) {
                WaitFor(writer->GetReadyEvent())
                    .ThrowOnError();
            }
            WriteRow(writer, 3);
        }
        EXPECT_EQ(0, batch->GetMaterializeRowsCallCount());
        WaitFor(writer->Close())
            .ThrowOnError();
        EXPECT_GT(writer->GetWrittenChunkSpecs().size(), 1u);
        auto sinks = TRange(Sinks_.data(), writer->GetWrittenChunkSpecs().size());
        EXPECT_EQ((std::vector<i64>{0, 1, 2, 3}), ReadValues(sinks));
        EXPECT_EQ(4, writer->GetDataStatistics().row_count());
    }).AsyncVia(queue->GetInvoker()).Run())
        .ThrowOnError();
}

TEST_F(TSchemalessMultiChunkWriterTest, ConsumerFlushWaitsForColumnarRotation)
{
    auto queue = New<TActionQueue>("ColumnarFlushTest");
    WaitFor(BIND([this] {
        auto allowRotation = NewPromise<void>();
        auto createSink = BIND([allowRotation, writerCount = 0] () mutable -> IChunkWriterPtr {
            if (++writerCount > 1) {
                // InitSession holds a spinlock, so WaitFor must not suspend this fiber.
                // The separate test action-queue thread releases the gate after checking Flush.
                auto rotationGate = allowRotation.ToFuture();
                while (!rotationGate.IsSet()) {
                }
            }
            return New<TMemoryWriter>(MakeRandomId(EObjectType::Chunk, TCellTag(1)));
        });
        auto writer = CreateProfilingMultiChunkWriter(
            CreateWriter(std::move(createSink)),
            GetCpuInstant());
        TWritingValueConsumer consumer(writer, CreateDisabledTypeConversionConfig());
        EXPECT_FALSE(writer->GetTimeToFirstBatch().has_value());
        consumer.Write(CreateBatch({1, 2}));
        EXPECT_TRUE(writer->GetTimeToFirstBatch().has_value());

        auto flush = consumer.Flush();
        bool flushWasPending = !flush.IsSet();
        allowRotation.Set();
        ASSERT_TRUE(flushWasPending);
        WaitFor(flush)
            .ThrowOnError();
        WaitFor(writer->Close())
            .ThrowOnError();
        EXPECT_EQ(1u, writer->GetWrittenChunkSpecs().size());
        EXPECT_EQ(2, writer->GetDataStatistics().row_count());
    }).AsyncVia(queue->GetInvoker()).Run())
        .ThrowOnError();
}

TEST_PI(
    TSchemalessMultiChunkWriterTest,
    ColumnarMaterializationFailure,
    ::testing::Bool())
{
    auto queue = New<TActionQueue>("ColumnarFailureTest");
    WaitFor(BIND([this] {
        auto writer = CreateProfilingMultiChunkWriter(CreateWriter(), GetCpuInstant());
        WriteRow(writer, 0);
        auto batch = CreateBatch({1, 2}, /*failMaterialization*/ true);
        auto* columnarWriter = VerifyDynamicCast<IColumnarUnversionedWriter*>(writer.Get());
        if (GetParam()) {
            TWritingValueConsumer consumer(writer, CreateDisabledTypeConversionConfig());
            consumer.Write(batch);
            EXPECT_THROW_WITH_SUBSTRING(
                WaitFor(consumer.Flush())
                    .ThrowOnError(),
                "Batch column materialization failure");
        } else {
            EXPECT_FALSE(columnarWriter->Write(batch));
        }
        EXPECT_EQ(0, batch->GetMaterializeRowsCallCount());
        EXPECT_THROW_WITH_SUBSTRING(
            WaitFor(writer->GetReadyEvent())
                .ThrowOnError(),
            "Batch column materialization failure");
        auto nextBatch = CreateBatch({3});
        EXPECT_FALSE(columnarWriter->Write(nextBatch));
        EXPECT_EQ(0, nextBatch->GetMaterializeRowsCallCount());
        EXPECT_THROW_WITH_SUBSTRING(
            WaitFor(writer->Close())
                .ThrowOnError(),
            "Batch column materialization failure");
        ASSERT_EQ(1u, writer->GetWrittenChunkSpecs().size());
        EXPECT_EQ((std::vector<i64>{0}), ReadValues(TRange(Sinks_.data(), 1)));
    }).AsyncVia(queue->GetInvoker()).Run())
        .ThrowOnError();
}

TEST_F(TSchemalessMultiChunkWriterTest, ConsumerRejectsUnsupportedWriter)
{
    auto queue = New<TActionQueue>("UnsupportedWriterTest");
    WaitFor(BIND([this] {
        Schema_ = New<TTableSchema>(std::vector<TColumnSchema>{
            TColumnSchema("value", EValueType::Int64),
        });
        auto sink = New<TMemoryWriter>();
        Options_->OptimizeFor = EOptimizeFor::Lookup;
        auto writer = CreateSchemalessChunkWriter(
            Config_,
            Options_,
            Schema_,
            TNameTable::FromSchema(*Schema_),
            sink,
            /*writeBlocksOptions*/ {});
        TWritingValueConsumer consumer(writer, CreateDisabledTypeConversionConfig());
        consumer.OnBeginRow();
        consumer.OnValue(MakeUnversionedInt64Value(7, consumer.GetNameTable()->GetId("value")));
        consumer.OnEndRow();
        auto batch = CreateBatch({1, 2});
        EXPECT_THROW_WITH_SUBSTRING(
            consumer.Write(batch),
            "Underlying writer does not support columnar writes");
        EXPECT_EQ(0, batch->GetMaterializeRowsCallCount());
        EXPECT_EQ(0, writer->GetDataStatistics().row_count());
        WaitFor(consumer.Flush())
            .ThrowOnError();
        WaitFor(writer->Close())
            .ThrowOnError();
        EXPECT_EQ((std::vector<i64>{7}), ReadValues(TRange(&sink, 1)));
    }).AsyncVia(queue->GetInvoker()).Run())
        .ThrowOnError();
}

TEST_F(TSchemalessMultiChunkWriterTest, SortedDenseAndDictionaryParity)
{
    Config_->DesiredChunkWeight = 1_GB;
    Config_->BlockSize = 1_KB;
    Config_->SampleRate = 0;
    std::array<std::string, 3> strings{"c", "b", "a"};
    for (auto order : {ESortOrder::Ascending, ESortOrder::Descending}) {
        Schema_ = New<TTableSchema>(std::vector{
            TColumnSchema("value", EValueType::Int64).SetSortOrder(order),
            TColumnSchema("text", EValueType::String).SetSortOrder(ESortOrder::Descending),
        });
        for (bool dictionary : {false, true}) {
            std::vector<TTestColumn> columns(2);
            for (int index = 0; index < 129; ++index) {
                columns[0].Values.push_back(MakeUnversionedInt64Value(index / 3));
                columns[1].Values.push_back(MakeUnversionedStringValue(strings[index % 3]));
            }
            if (order == ESortOrder::Descending) {
                std::reverse(columns[0].Values.begin(), columns[0].Values.end());
            }

            if (dictionary) {
                for (auto& column : columns) {
                    column.DictionaryIndexes.emplace();
                    for (int index = 0; index < 129; ++index) {
                        column.DictionaryIndexes->push_back(index + 1);
                    }
                }
            }

            for (int startIndex : {0, 63, 64, 65}) {
                CheckColumnarParity(columns, /*inputRowCount*/ 129, startIndex, /*rowCount*/ 64);
            }
        }
    }
}

TEST_F(TSchemalessMultiChunkWriterTest, SortedUniquenessAcrossBatchesAndChunks)
{
    Schema_ = New<TTableSchema>(
        std::vector{
            TColumnSchema("value", EValueType::Int64).SetSortOrder(ESortOrder::Ascending),
        },
        /*strict*/ true,
        /*uniqueKeys*/ true);
    Options_->ValidateUniqueKeys = true;
    for (bool acrossBatches : {false, true}) {
        auto writer = CreateWriter();
        if (acrossBatches) {
            WriteBatch(writer, New<TColumnarBatch>(1, NameTable_->GetId("value")));
        }

        std::vector<TTestColumn> columns{{
            .Values = {MakeUnversionedInt64Value(1)},
        }};
        if (!acrossBatches) {
            columns[0].Values.push_back(MakeUnversionedInt64Value(1));
        }
        EXPECT_THROW_WITH_SUBSTRING(
            WriteBatch(
                writer,
                CreateTestBatch(Schema_, NameTable_, columns, std::ssize(columns[0].Values))),
            "Duplicate key");
    }
}

TEST_F(TSchemalessMultiChunkWriterTest, SortedNullKeysAndValidationDisabled)
{
    Schema_ = New<TTableSchema>(std::vector{
        TColumnSchema("value", EValueType::Int64).SetSortOrder(ESortOrder::Ascending),
    });
    Config_->DesiredChunkWeight = 1_GB;
    Config_->SampleRate = 0;
    std::vector<TTestColumn> columns{{
        .Values = {
            MakeUnversionedNullValue(),
            MakeUnversionedNullValue(),
            MakeUnversionedInt64Value(1),
            MakeUnversionedInt64Value(1),
        },
    }};
    CheckColumnarParity(columns, /*inputRowCount*/ 4, /*startIndex*/ 0, /*rowCount*/ 4);

    Options_->ValidateSorted = false;
    auto writer = CreateWriter();
    columns = {{
        .Values = {MakeUnversionedInt64Value(2), MakeUnversionedInt64Value(1)},
    }};
    WriteBatch(writer, CreateTestBatch(Schema_, NameTable_, columns, /*rowCount*/ 2));
    WaitFor(writer->Close())
        .ThrowOnError();
    EXPECT_EQ(2, writer->GetDataStatistics().row_count());
}

TEST_F(TSchemalessMultiChunkWriterTest, SortedInitialKeyAndBoundaryCallback)
{
    Schema_ = New<TTableSchema>(std::vector{
        TColumnSchema("value", EValueType::Int64).SetSortOrder(ESortOrder::Ascending),
    });
    std::array<TUnversionedValue, 1> values{MakeUnversionedInt64Value(5)};
    auto lastKey = TLegacyOwningKey(TRange(values));
    {
        auto writer = CreateWriter(/*factory*/ {}, lastKey);
        EXPECT_THROW_WITH_SUBSTRING(
            WriteBatch(writer, New<TColumnarBatch>(4, NameTable_->GetId("value"))),
            "Sort order violation");
    }

    {
        int boundaryCount = 0;
        auto writer = CreateWriter(
            /*factory*/ {},
            lastKey,
            BIND([&] (TKey firstKey, TKey lastKey) {
                ++boundaryCount;
                EXPECT_EQ(6, firstKey[0].Data.Int64);
                EXPECT_EQ(6, lastKey[0].Data.Int64);
            }));
        auto sink = Sinks_.back();
        WriteBatch(writer, New<TColumnarBatch>(6, NameTable_->GetId("value")));
        WaitFor(writer->Close())
            .ThrowOnError();
        EXPECT_EQ(1, boundaryCount);
        auto rows = ReadRows(sink);
        ASSERT_EQ(1u, rows.size());
        EXPECT_EQ(6, rows[0][0].Data.Int64);
    }
}

TEST_F(TSchemalessMultiChunkWriterTest, SortedKeyWeightLimitWithProducerWeights)
{
    Schema_ = New<TTableSchema>(std::vector{
        TColumnSchema("text", EValueType::String).SetSortOrder(ESortOrder::Ascending),
        TColumnSchema("value", EValueType::Int64).SetSortOrder(ESortOrder::Ascending),
    });
    Config_->MaxKeyWeight = 14;
    Config_->DesiredChunkWeight = 1_GB;
    Options_->ValidateKeyWeight = true;
    for (bool validateSorted : {false, true}) {
        Options_->ValidateSorted = validateSorted;
        for (int oversizedRow = 0; oversizedRow < 4; ++oversizedRow) {
            std::array<std::string, 4> keys{"a", "b", "c", "d"};
            keys[oversizedRow].resize(5, keys[oversizedRow].front());
            std::vector<TTestColumn> columns(2);
            for (const auto& key : keys) {
                columns[0].Values.push_back(MakeUnversionedStringValue(key));
                columns[1].Values.push_back(MakeUnversionedInt64Value(0));
            }
            for (bool dictionary : {false, true}) {
                if (dictionary) {
                    columns[0].DictionaryIndexes = std::vector<ui32>{1, 2, 3, 4};
                }
                for (bool producerWeights : {false, true}) {
                    auto writer = CreateWriter();
                    auto batch = CreateTestBatch(Schema_, NameTable_, columns, /*rowCount*/ 4);
                    if (!producerWeights) {
                        batch = New<TColumnarSlice>(batch, /*startIndex*/ 0, /*rowCount*/ 4);
                    }
                    EXPECT_THROW_WITH_SUBSTRING(
                        WriteBatch(writer, batch),
                        "Key weight is too large");
                }
            }
        }
    }
}

TEST_F(TSchemalessMultiChunkWriterTest, SortedColumnarThenScalarOrderViolation)
{
    Schema_ = New<TTableSchema>(std::vector{
        TColumnSchema("value", EValueType::Int64).SetSortOrder(ESortOrder::Ascending),
    });
    auto writer = CreateWriter();
    WriteBatch(writer, New<TColumnarBatch>(3, NameTable_->GetId("value")));
    EXPECT_THROW_WITH_SUBSTRING(WriteRow(writer, 2), "Sort order violation");
    EXPECT_THROW_WITH_SUBSTRING(
        WaitFor(writer->Close())
            .ThrowOnError(),
        "Sort order violation");
}

TEST_F(TSchemalessMultiChunkWriterTest, SortedStringKeyLifetimeAcrossChunks)
{
    Schema_ = New<TTableSchema>(std::vector{
        TColumnSchema("text", EValueType::String).SetSortOrder(ESortOrder::Ascending),
    });
    auto writer = CreateWriter();
    for (char character : {'a', 'b', 'c'}) {
        std::string key(256, character);
        std::vector<TTestColumn> columns{{
            .Values = {MakeUnversionedStringValue(key)},
            .DictionaryIndexes = std::vector<ui32>{1},
        }};
        WriteBatch(writer, CreateTestBatch(Schema_, NameTable_, columns, /*rowCount*/ 1));
    }

    WaitFor(writer->Close())
        .ThrowOnError();
    ASSERT_EQ(3u, writer->GetWrittenChunkSpecs().size());
    for (int index = 0; index < 3; ++index) {
        auto rows = ReadRows(Sinks_[index]);
        ASSERT_EQ(1u, rows.size());
        EXPECT_EQ(std::string(256, 'a' + index), rows[0][0].AsStringBuf());
    }
}

TEST_F(TSchemalessMultiChunkWriterTest, SortedKeyTypeValidation)
{
    Schema_ = New<TTableSchema>(std::vector{
        TColumnSchema("value", EValueType::String).SetSortOrder(ESortOrder::Ascending),
    });
    auto writer = CreateWriter();
    EXPECT_THROW_WITH_SUBSTRING(
        WriteBatch(writer, New<TColumnarBatch>(1, NameTable_->GetId("value"))),
        "Invalid type: expected");
}

TEST_F(TSchemalessMultiChunkWriterTest, SortedEmptyBatchPreservesPreviousKey)
{
    Schema_ = New<TTableSchema>(std::vector{
        TColumnSchema("value", EValueType::Int64).SetSortOrder(ESortOrder::Ascending),
    });
    auto writer = CreateWriter();
    WriteBatch(writer, New<TColumnarBatch>(3, NameTable_->GetId("value")));
    WriteBatch(writer, CreateTestBatch(Schema_, NameTable_, {TTestColumn{}}, /*rowCount*/ 0));
    EXPECT_THROW_WITH_SUBSTRING(
        WriteBatch(writer, New<TColumnarBatch>(2, NameTable_->GetId("value"))),
        "Sort order violation");
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarRotationWithoutRowMaterialization)
{
    Schema_ = New<TTableSchema>(std::vector{
        TColumnSchema("value", EValueType::Int64).SetStableName(TColumnStableName("original_value")),
        TColumnSchema("text", EValueType::String),
    });
    auto writer = CreateWriter();
    for (int index = 0; index < 3; ++index) {
        auto batch = New<TColumnarBatch>(index, NameTable_->GetId("value"));
        EXPECT_FALSE(VerifyDynamicCast<IColumnarUnversionedWriter*>(writer.Get())->Write(batch));
        WaitFor(writer->GetReadyEvent())
            .ThrowOnError();
        EXPECT_EQ(0, batch->MaterializationCount);
    }
    WaitFor(writer->Close())
        .ThrowOnError();
    ASSERT_EQ(3u, writer->GetWrittenChunkSpecs().size());
    EXPECT_EQ(3, writer->GetDataStatistics().row_count());
    for (int index = 0; index < 3; ++index) {
        auto reader = CreateReader(Sinks_[index]);
        int rowCount = 0;
        while (auto batch = reader->Read()) {
            for (auto row : batch->MaterializeRows()) {
                ++rowCount;
                EXPECT_EQ(index, row[0].Data.Int64);
                EXPECT_EQ(EValueType::Null, row[1].Type);
            }
            WaitFor(reader->GetReadyEvent())
                .ThrowOnError();
        }
        EXPECT_EQ(1, rowCount);
    }
}

TEST_F(TSchemalessMultiChunkWriterTest, ProducerWeightsSurviveOrdering)
{
    Config_->DesiredChunkWeight = 1_GB;
    for (bool producerWeights : {false, true}) {
        auto writer = CreateWriter();
        auto batch = New<TColumnarBatch>(17, NameTable_->GetId("value"));
        std::array<i64, 1> weights{9};
        if (producerWeights) {
            batch->Weights = TRowBatchDataWeights{TRange(weights), 8};
        }
        WriteBatch(writer, batch);
        WaitFor(writer->Close())
            .ThrowOnError();
        EXPECT_GT(batch->WeightReadCount, 0);
        EXPECT_EQ(0, batch->MaterializationCount);
        EXPECT_EQ(9, writer->GetDataStatistics().data_weight());
        auto rows = ReadRows(Sinks_.back());
        ASSERT_EQ(1u, rows.size());
        EXPECT_EQ(17, rows[0][0].Data.Int64);
        EXPECT_EQ(EValueType::Null, rows[0][1].Type);
    }
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnDescriptorFailure)
{
    auto writer = CreateWriter();
    auto batch = New<TColumnarBatch>(0, NameTable_->GetId("value"));
    batch->FailColumnMaterialization = true;
    EXPECT_FALSE(VerifyDynamicCast<IColumnarUnversionedWriter*>(writer.Get())->Write(batch));
    EXPECT_THROW_WITH_SUBSTRING(
        WaitFor(writer->GetReadyEvent())
            .ThrowOnError(),
        "Test column materialization failure");
    EXPECT_EQ(0, batch->MaterializationCount);
    EXPECT_TRUE(writer->GetWrittenChunkSpecs().empty());
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarDenseAndDictionarySlices)
{
    Schema_ = New<TTableSchema>(std::vector<TColumnSchema>{
        TColumnSchema("signed", EValueType::Int64).SetGroup("numbers"),
        TColumnSchema("unsigned", EValueType::Uint64).SetGroup("numbers"),
        TColumnSchema("double", EValueType::Double),
        TColumnSchema("boolean", EValueType::Boolean),
        TColumnSchema("string", EValueType::String),
        TColumnSchema("null", EValueType::Null),
        TColumnSchema("any", EValueType::Any),
        TColumnSchema(
            "composite",
            OptionalLogicalType(ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))),
    });
    Config_->DesiredChunkWeight = 1_GB;
    Config_->BlockSize = 1_KB;
    Config_->SampleRate = 0;
    std::string longString(2048, 'x');
    std::vector<TUnversionedValue> seeds{
        MakeUnversionedInt64Value(std::numeric_limits<i64>::min()),
        MakeUnversionedUint64Value(std::numeric_limits<ui64>::max()),
        MakeUnversionedDoubleValue(std::numeric_limits<double>::infinity()),
        MakeUnversionedBooleanValue(true),
        MakeUnversionedStringValue(longString),
        MakeUnversionedNullValue(),
        MakeUnversionedAnyValue("[1;2;]"),
        MakeUnversionedCompositeValue("[1;2;]"),
    };
    for (bool dictionary : {false, true}) {
        std::vector<TTestColumn> columns(seeds.size());
        for (int columnIndex = 0; columnIndex < std::ssize(seeds); ++columnIndex) {
            auto& column = columns[columnIndex];
            if (dictionary) {
                column.Values = {seeds[columnIndex], seeds[columnIndex]};
                column.DictionaryIndexes.emplace();
            }
            for (int rowIndex = 0; rowIndex < 129; ++rowIndex) {
                if (dictionary) {
                    column.DictionaryIndexes->push_back(rowIndex % 3);
                } else {
                    column.Values.push_back(rowIndex % 3
                        ? seeds[columnIndex]
                        : MakeUnversionedNullValue());
                }
            }
        }
        for (int startIndex : {0, 63, 64, 65}) {
            CheckColumnarParity(columns, /*inputRowCount*/ 129, startIndex, /*rowCount*/ 64);
        }
    }
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarSamplesAndStatisticsOptions)
{
    Config_->DesiredChunkWeight = 1_GB;
    std::vector<TTestColumn> columns{
        {.Values = {MakeUnversionedInt64Value(1), MakeUnversionedNullValue()}},
        {.Values = {MakeUnversionedStringValue(""), MakeUnversionedStringValue("text")}},
    };
    for (double sampleRate : {0.0, 1.0}) {
        for (bool valueStatistics : {false, true}) {
            for (bool largeStatistics : {false, true}) {
                Config_->SampleRate = sampleRate;
                Config_->EnableLargeColumnarStatistics = largeStatistics;
                Options_->EnableColumnarValueStatistics = valueStatistics;
                Options_->EnableRowCountInColumnarStatistics = valueStatistics;
                CheckColumnarParity(columns, /*inputRowCount*/ 2, /*startIndex*/ 0, /*rowCount*/ 2);
            }
        }
    }
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarLargeSamples)
{
    Schema_ = New<TTableSchema>(std::vector{
        TColumnSchema("text", EValueType::String),
        TColumnSchema("any", EValueType::Any),
    });
    Config_->DesiredChunkWeight = 1_GB;
    std::string longString(2 * MaxSampleSize, 'x');
    auto longYson = "[\"" + longString + "\";]";
    std::vector<TTestColumn> columns{
        {.Values = {MakeUnversionedStringValue(longString), MakeUnversionedStringValue("text")}},
        {.Values = {MakeUnversionedAnyValue(longYson), MakeUnversionedAnyValue("[1;2;]")}},
    };
    for (double sampleRate : {0.0, 1.0}) {
        Config_->SampleRate = sampleRate;
        CheckColumnarParity(columns, /*inputRowCount*/ 2, /*startIndex*/ 0, /*rowCount*/ 2);
    }
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarRowWeightLimit)
{
    Schema_ = New<TTableSchema>(std::vector{TColumnSchema("text", EValueType::String)});
    Config_->MaxRowWeight = 10;
    Options_->ValidateRowWeight = true;
    std::vector<TTestColumn> columns{
        {
            .Values = {MakeUnversionedStringValue("123456789"), MakeUnversionedStringValue("unused")},
            .DictionaryIndexes = std::vector<ui32>{0, 1, 1},
        },
    };
    auto writer = CreateWriter();
    EXPECT_THROW_WITH_SUBSTRING(
        WriteBatch(writer, CreateTestBatch(Schema_, NameTable_, columns, 3)),
        "Row weight is too large");
    Options_->ValidateRowWeight = false;
    writer = CreateWriter();
    WriteBatch(writer, CreateTestBatch(Schema_, NameTable_, columns, 3));
    WaitFor(writer->Close())
        .ThrowOnError();
    EXPECT_EQ(3, writer->GetDataStatistics().row_count());
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarAnyConversions)
{
    Config_->DesiredChunkWeight = 1_GB;
    Config_->SampleRate = 0;
    auto integerSchema = New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::Int64)});
    auto anySchema = New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::Any)});
    auto compositeSchema = New<TTableSchema>(std::vector{
        TColumnSchema("value", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))),
    });
    Schema_ = anySchema;
    CheckColumnarParity(
        {{.Values = {MakeUnversionedInt64Value(42)}}},
        /*inputRowCount*/ 1,
        /*startIndex*/ 0,
        /*rowCount*/ 1,
        integerSchema);
    Schema_ = compositeSchema;
    Options_->CastAnyToComposite = true;
    CheckColumnarParity(
        {{.Values = {MakeUnversionedAnyValue("[42;]")}, .DictionaryIndexes = std::vector<ui32>{1, 1}}},
        /*inputRowCount*/ 2,
        /*startIndex*/ 0,
        /*rowCount*/ 2,
        anySchema);
    Schema_ = anySchema;
    Options_->CastCompositeToAny = true;
    CheckColumnarParity(
        {{.Values = {MakeUnversionedCompositeValue("[42;]")}, .DictionaryIndexes = std::vector<ui32>{1, 1}}},
        /*inputRowCount*/ 2,
        /*startIndex*/ 0,
        /*rowCount*/ 2,
        compositeSchema);
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarFloatingPoint)
{
    Schema_ = New<TTableSchema>(std::vector{
        TColumnSchema(
            "value",
            OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Float))),
    });
    Config_->DesiredChunkWeight = 1_GB;
    Config_->SampleRate = 0;
    CheckColumnarParity(
        {
            {
                .Values = {
                    MakeUnversionedDoubleValue(-0.0),
                    MakeUnversionedDoubleValue(std::numeric_limits<double>::quiet_NaN()),
                    MakeUnversionedDoubleValue(std::numeric_limits<double>::infinity()),
                    MakeUnversionedDoubleValue(0.25),
                    MakeUnversionedNullValue(),
                },
            },
        },
        /*inputRowCount*/ 5,
        /*startIndex*/ 0,
        /*rowCount*/ 5);
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarUnusedDictionaryValues)
{
    Schema_ = New<TTableSchema>(std::vector{TColumnSchema("text", EValueType::String)});
    Config_->DesiredChunkWeight = 1_GB;
    Config_->MaxRowWeight = 10;
    Options_->ValidateRowWeight = true;
    Config_->SampleRate = 0;
    std::string unused(1000, 'z');
    std::vector<TTestColumn> columns{
        {
            .Values = {MakeUnversionedStringValue("small"), MakeUnversionedStringValue(unused)},
            .DictionaryIndexes = std::vector<ui32>{2, 1, 0, 1},
        },
    };
    CheckColumnarParity(columns, /*inputRowCount*/ 4, /*startIndex*/ 1, /*rowCount*/ 3);
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarValidationFailureIsPermanent)
{
    Schema_ = New<TTableSchema>(std::vector{
        TColumnSchema("value", EValueType::Int64),
        TColumnSchema("text", EValueType::String).SetRequired(true),
    });
    Config_->DesiredChunkWeight = 1_GB;
    Config_->BlockSize = 16;
    Config_->MaxDataWeightBetweenBlocks = 1;
    Options_->ConsiderMinRowRangeDataWeight = false;
    std::vector<TTestColumn> columns{
        {.Values = {MakeUnversionedInt64Value(1), MakeUnversionedInt64Value(2)}},
        {.Values = {MakeUnversionedStringValue("first row is valid"), MakeUnversionedNullValue()}},
    };
    for (bool dictionary : {false, true}) {
        if (dictionary) {
            for (auto& column : columns) {
                column.DictionaryIndexes = std::vector<ui32>{1, 2};
            }
        }
        auto writer = CreateWriter();
        auto batch = CreateTestBatch(Schema_, NameTable_, columns, 2);
        EXPECT_THROW_WITH_SUBSTRING(WriteBatch(writer, batch), "Required column");
        EXPECT_GT(writer->GetDataStatistics().row_count(), 0);
        auto subsequent = New<TColumnarBatch>(0, NameTable_->GetId("value"));
        subsequent->FailColumnMaterialization = true;
        EXPECT_FALSE(VerifyDynamicCast<IColumnarUnversionedWriter*>(writer.Get())->Write(subsequent));
        EXPECT_THROW_WITH_SUBSTRING(
            WaitFor(writer->Close())
                .ThrowOnError(),
            "Required column");
        EXPECT_THROW_WITH_SUBSTRING(
            WaitFor(writer->GetReadyEvent())
                .ThrowOnError(),
            "Required column");
        EXPECT_TRUE(writer->GetWrittenChunkSpecs().empty());
    }
}

TEST_F(TSchemalessMultiChunkWriterTest, DirectColumnarValidationFailureThrows)
{
    Schema_ = New<TTableSchema>(std::vector{
        TColumnSchema("value", EValueType::Int64),
        TColumnSchema("text", EValueType::String).SetRequired(true),
    });
    auto nameTable = TNameTable::FromSchema(*Schema_);
    auto writer = CreateSchemalessChunkWriter(
        Config_,
        Options_,
        Schema_,
        nameTable,
        New<TMemoryWriter>(),
        /*writeBlocksOptions*/ {});
    std::vector<TTestColumn> columns{
        {.Values = {MakeUnversionedInt64Value(1)}},
        {.Values = {MakeUnversionedNullValue()}},
    };
    auto batch = CreateTestBatch(Schema_, nameTable, columns, 1);
    auto* columnarWriter = VerifyDynamicCast<IColumnarUnversionedWriter*>(writer.Get());
    EXPECT_THROW_WITH_SUBSTRING(static_cast<void>(columnarWriter->Write(batch)), "Required column");
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarYsonValidationInWriter)
{
    Schema_ = New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::Any)});
    for (bool validateYson : {false, true}) {
        Options_->ValidateAnyIsValidYson = validateYson;
        for (const auto& text : std::vector<std::string>{"", "{", "<a=1>1"}) {
            if (!validateYson && text != "<a=1>1") {
                continue;
            }
            auto writer = CreateWriter();
            auto batch = CreateTestBatch(
                Schema_,
                NameTable_,
                {
                    {
                        .Values = {MakeUnversionedAnyValue(text)},
                        .DictionaryIndexes = std::vector<ui32>{1, 1},
                    },
                },
                /*rowCount*/ 2);
            if (validateYson) {
                EXPECT_THROW_WITH_SUBSTRING(WriteBatch(writer, batch), "Error validating column");
                EXPECT_THROW_WITH_SUBSTRING(
                    WaitFor(writer->Close())
                        .ThrowOnError(),
                    "Error validating column");
                EXPECT_TRUE(writer->GetWrittenChunkSpecs().empty());
            } else {
                WriteBatch(writer, batch);
                WaitFor(writer->Close())
                    .ThrowOnError();
                EXPECT_EQ(2, writer->GetDataStatistics().row_count());
            }
        }
    }
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarCompositeValidationInWriter)
{
    Schema_ = New<TTableSchema>(std::vector{
        TColumnSchema("value", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))),
    });
    std::vector<TTestColumn> columns{
        {
            .Values = {
                MakeUnversionedCompositeValue("[1;]"),
                MakeUnversionedCompositeValue("\"bad\""),
            },
            .DictionaryIndexes = std::vector<ui32>{1, 1},
        },
    };
    auto writer = CreateWriter();
    WriteBatch(writer, CreateTestBatch(Schema_, NameTable_, columns, 2));
    WaitFor(writer->Close())
        .ThrowOnError();
    EXPECT_EQ(2, writer->GetDataStatistics().row_count());
    columns[0].DictionaryIndexes = std::vector<ui32>{1, 2};
    writer = CreateWriter();
    EXPECT_THROW_WITH_SUBSTRING(
        WriteBatch(writer, CreateTestBatch(Schema_, NameTable_, columns, 2)),
        "Error validating column");
    EXPECT_THROW_WITH_SUBSTRING(
        WaitFor(writer->Close())
            .ThrowOnError(),
        "Error validating column");
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarDigestRejectionBeforeMaterialization)
{
    Options_->ComputeDigest = true;
    auto writer = CreateWriter();
    auto batch = New<TColumnarBatch>(0, NameTable_->GetId("value"));
    batch->FailColumnMaterialization = true;
    EXPECT_THROW_WITH_SUBSTRING(WriteBatch(writer, batch), "Row digests are not supported");
    EXPECT_EQ(0, batch->MaterializationCount);
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarRequiredColumn)
{
    Schema_ = New<TTableSchema>(std::vector{
        TColumnSchema("value", EValueType::Int64),
        TColumnSchema("text", EValueType::String).SetRequired(true),
    });
    auto writer = CreateWriter();
    auto batch = New<TColumnarBatch>(0, NameTable_->GetId("value"));
    auto* columnarWriter = VerifyDynamicCast<IColumnarUnversionedWriter*>(writer.Get());
    EXPECT_FALSE(columnarWriter->Write(batch));
    EXPECT_FALSE(WaitFor(writer->GetReadyEvent()).IsOK());
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarUnsupportedSchema)
{
    for (const auto& schema : {
        New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::Int64)}, false),
        New<TTableSchema>(std::vector{
            TColumnSchema("text", EValueType::String).SetMaxInlineHunkSize(10),
        }),
    })
    {
        Schema_ = schema;
        auto writer = CreateWriter();
        auto batch = New<TColumnarBatch>(0, NameTable_->GetId("value"));
        batch->FailColumnMaterialization = true;
        EXPECT_THROW_WITH_SUBSTRING(WriteBatch(writer, batch), "Unsupported schema or mode");
    }
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarDuplicateAndRleColumns)
{
    auto duplicateBatch = New<TColumnarBatch>(0, NameTable_->GetId("value"));
    duplicateBatch->DuplicateColumn = true;
    EXPECT_THROW_WITH_SUBSTRING(WriteBatch(CreateWriter(), duplicateBatch), "Duplicate column");
    auto rleBatch = New<TColumnarBatch>(0, NameTable_->GetId("value"));
    rleBatch->RleEncoded = true;
    EXPECT_THROW_WITH_SUBSTRING(WriteBatch(CreateWriter(), rleBatch), "RLE columns");
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarUnknownColumn)
{
    int id = NameTable_->RegisterName("unknown_column");
    auto batch = New<TColumnarBatch>(0, id);
    EXPECT_THROW_WITH_SUBSTRING(WriteBatch(CreateWriter(), batch), "in strict schema");
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarTypeMismatch)
{
    Schema_ = New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::String)});
    auto writer = CreateWriter();
    auto batch = New<TColumnarBatch>(0, NameTable_->GetId("value"));
    EXPECT_THROW_WITH_SUBSTRING(WriteBatch(writer, batch), "Invalid type: expected");
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarEmptyStringAndFalse)
{
    Schema_ = New<TTableSchema>(std::vector{
        TColumnSchema("text", EValueType::String),
        TColumnSchema("boolean", EValueType::Boolean),
    });
    Config_->DesiredChunkWeight = 1_GB;
    Config_->SampleRate = 0;
    CheckColumnarParity(
        {
            {
                .Values = {
                    MakeUnversionedNullValue(),
                    MakeUnversionedStringValue(""),
                    MakeUnversionedStringValue("text"),
                },
            },
            {
                .Values = {
                    MakeUnversionedNullValue(),
                    MakeUnversionedBooleanValue(false),
                    MakeUnversionedBooleanValue(true),
                },
            },
        },
        /*inputRowCount*/ 3,
        /*startIndex*/ 0,
        /*rowCount*/ 3);
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarEmptyAndZeroColumnBatches)
{
    for (int columnCount : {0, 1}) {
        Schema_ = New<TTableSchema>(columnCount
            ? std::vector{TColumnSchema("value", EValueType::Int64)}
            : std::vector<TColumnSchema>{});
        auto writer = CreateWriter();
        auto batch = CreateTestBatch(
            Schema_,
            NameTable_,
            std::vector<TTestColumn>(columnCount),
            /*rowCount*/ 0);
        WriteBatch(
            writer,
            New<TColumnarSlice>(std::move(batch), /*startIndex*/ 0, /*rowCount*/ 0));
        WaitFor(writer->Close())
            .ThrowOnError();
        EXPECT_TRUE(writer->GetWrittenChunkSpecs().empty());
    }
    Schema_ = New<TTableSchema>(std::vector<TColumnSchema>{});
    auto writer = CreateWriter();
    auto sink = Sinks_.back();
    WriteBatch(writer, CreateTestBatch(Schema_, NameTable_, {}, /*rowCount*/ 65));
    WaitFor(writer->Close())
        .ThrowOnError();
    EXPECT_EQ(65, writer->GetDataStatistics().row_count());
    ASSERT_EQ(1u, writer->GetWrittenChunkSpecs().size());
    EXPECT_EQ(65u, ReadRows(sink).size());
}

TEST_F(TSchemalessMultiChunkWriterTest, ColumnarSegmentsAcrossBatches)
{
    Schema_ = New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::Int64)});
    Config_->DesiredChunkWeight = 1_GB;
    Config_->BlockSize = 16_MB;
    auto writer = CreateWriter();
    constexpr int BatchRowCount = 70000;
    for (int batchIndex = 0; batchIndex < 3; ++batchIndex) {
        std::vector<TTestColumn> columns{
            {
                .Values = {MakeUnversionedInt64Value(17)},
                .DictionaryIndexes = std::vector<ui32>(BatchRowCount, 1),
            },
        };
        WriteBatch(
            writer,
            New<TColumnarSlice>(
                CreateTestBatch(Schema_, NameTable_, columns, BatchRowCount),
                /*startIndex*/ 0,
                BatchRowCount));
    }
    WaitFor(writer->Close())
        .ThrowOnError();
    auto rows = ReadRows(Sinks_.front());
    ASSERT_EQ(3 * BatchRowCount, std::ssize(rows));
    for (const auto& row : rows) {
        EXPECT_EQ(17, row[0].Data.Int64);
    }
}

TEST_F(TSchemalessMultiChunkWriterTest, EmptyInput)
{
    auto writer = CreateWriter();
    WaitFor(writer->Close())
        .ThrowOnError();
    EXPECT_EQ(1u, Sinks_.size());
    EXPECT_TRUE(writer->GetWrittenChunkSpecs().empty());
    EXPECT_EQ(0, writer->GetDataStatistics().row_count());
}

TEST_F(TSchemalessMultiChunkWriterTest, RotationAndReadback)
{
    Schema_ = New<TTableSchema>(std::vector<TColumnSchema>{
        TColumnSchema("value", EValueType::Int64)
            .SetStableName(TColumnStableName("original_value")).SetGroup("numbers"),
        TColumnSchema("text", EValueType::String).SetGroup("strings"),
    });
    auto writer = CreateWriter();
    for (int index = 0; index < 3; ++index) {
        WriteRow(writer, index);
        EXPECT_EQ(index + 1, writer->GetDataStatistics().row_count());
    }
    WaitFor(writer->Close())
        .ThrowOnError();
    ASSERT_EQ(3u, writer->GetWrittenChunkSpecs().size());
    ASSERT_EQ(4u, Sinks_.size());
    ASSERT_EQ(3u, writer->GetWrittenChunkReplicasInfos().size());
    i64 expectedValue = 0;
    i64 diskSpace = 0;
    for (int index = 0; index < 3; ++index) {
        const auto& sink = Sinks_[index];
        const auto& spec = writer->GetWrittenChunkSpecs()[index];
        EXPECT_EQ(sink->GetChunkId(), FromProto<TChunkId>(spec.chunk_id()));
        EXPECT_EQ(42, spec.table_index());
        EXPECT_EQ(0, spec.replicas_size());
        diskSpace += sink->GetChunkInfo().disk_space();
        for (const auto& block : sink->GetBlocks()) {
            block.CheckChecksum()
                .ThrowOnError();
        }
        auto reader = CreateReader(sink);
        while (auto batch = reader->Read()) {
            for (auto row : batch->MaterializeRows()) {
                ASSERT_EQ(2u, row.GetCount());
                EXPECT_EQ(expectedValue++, row[0].Data.Int64);
                EXPECT_EQ(reader->GetNameTable()->GetId("value"), row[0].Id);
                EXPECT_EQ(EValueType::Null, row[1].Type);
            }
            WaitFor(reader->GetReadyEvent())
                .ThrowOnError();
        }
    }
    EXPECT_EQ(3, expectedValue);
    auto statistics = writer->GetDataStatistics();
    EXPECT_EQ(3, statistics.row_count());
    EXPECT_EQ(3, statistics.chunk_count());
    EXPECT_EQ(diskSpace, statistics.regular_disk_space());
    EXPECT_EQ(diskSpace, statistics.compressed_data_size());
}

TEST_F(TSchemalessMultiChunkWriterTest, RotationFactoryError)
{
    int invocationCount = 0;
    auto writer = CreateWriter(BIND([&] () -> IChunkWriterPtr {
        if (++invocationCount == 2) {
            THROW_ERROR_EXCEPTION("rotation factory failure");
        }
        return New<TMemoryWriter>(MakeRandomId(EObjectType::Chunk, TCellTag(1)));
    }));
    // DesiredChunkWeight is 1, so the first row triggers rotation and the second factory call.
    EXPECT_THROW_WITH_SUBSTRING(WriteRow(writer, 1), "rotation factory failure");
    EXPECT_EQ(1u, writer->GetWrittenChunkSpecs().size());
}

TEST_F(TSchemalessMultiChunkWriterTest, FinalPartialBlock)
{
    Config_->DesiredChunkWeight = 1_GB;
    auto writer = CreateWriter();
    for (int index = 0; index < 10; ++index) {
        WriteRow(writer, index);
    }
    EXPECT_EQ(10, writer->GetDataStatistics().row_count());
    WaitFor(writer->Close())
        .ThrowOnError();
    EXPECT_EQ(1u, Sinks_.size());
    EXPECT_EQ(1u, writer->GetWrittenChunkSpecs().size());
    EXPECT_EQ(10, writer->GetDataStatistics().row_count());
    EXPECT_EQ(10, Sinks_.front()->GetDataStatistics().row_count());
}

TEST_F(TSchemalessMultiChunkWriterTest, ZeroColumnSchema)
{
    Schema_ = New<TTableSchema>();
    Config_->DesiredChunkWeight = 1_GB;
    auto writer = CreateWriter();
    auto owningRow = TUnversionedOwningRow(TRange<TUnversionedValue>());
    TUnversionedRow row = owningRow;
    ASSERT_TRUE(writer->Write(TRange(&row, 1)));
    WaitFor(writer->Close())
        .ThrowOnError();
    ASSERT_EQ(1u, writer->GetWrittenChunkSpecs().size());
    EXPECT_EQ(1, writer->GetDataStatistics().row_count());
}

TEST_PI(
    TSchemalessMultiChunkWriterTest,
    RequiredAndTypeErrors,
    ::testing::Values(EValueType::Null, EValueType::Boolean),
    EValueType)
{
    Schema_ = New<TTableSchema>(std::vector<TColumnSchema>{
        TColumnSchema("value", EValueType::Int64).SetRequired(true),
    });
    auto columnId = NameTable_->GetId("value");
    auto cell = GetParam() == EValueType::Null
        ? MakeUnversionedNullValue(columnId)
        : MakeUnversionedBooleanValue(true, columnId);
    auto writer = CreateWriter();
    auto owningRow = TUnversionedOwningRow(TRange(&cell, 1));
    TUnversionedRow row = owningRow;
    EXPECT_FALSE(writer->Write(TRange(&row, 1)));
    EXPECT_FALSE(WaitFor(writer->GetReadyEvent()).IsOK());
    EXPECT_TRUE(writer->GetWrittenChunkSpecs().empty());
}

TEST_F(TSchemalessMultiChunkWriterTest, DenseLargeRow)
{
    Config_->DesiredChunkWeight = 1_GB;
    Config_->BlockSize = 1_KB;
    auto writer = CreateWriter();
    std::string text(1_MB, 'x');
    std::vector<TUnversionedValue> values{
        MakeUnversionedStringValue(text, NameTable_->GetId("text")),
        MakeUnversionedInt64Value(17, NameTable_->GetId("value")),
    };
    auto owningRow = TUnversionedOwningRow(values);
    TUnversionedRow row = owningRow;
    if (!writer->Write(TRange(&row, 1))) {
        WaitFor(writer->GetReadyEvent())
            .ThrowOnError();
    }
    WaitFor(writer->Close())
        .ThrowOnError();
    ASSERT_EQ(1u, writer->GetWrittenChunkSpecs().size());
    auto reader = CreateReader(Sinks_.front());
    int rowCount = 0;
    while (auto batch = reader->Read()) {
        for (auto actual : batch->MaterializeRows()) {
            ++rowCount;
            ASSERT_EQ(2u, actual.GetCount());
            EXPECT_EQ(17, actual[0].Data.Int64);
            EXPECT_EQ(text, actual[1].AsStringBuf());
        }
        WaitFor(reader->GetReadyEvent())
            .ThrowOnError();
    }
    EXPECT_EQ(1, rowCount);
    EXPECT_GT(
        writer->GetDataStatistics().uncompressed_data_size(),
        writer->GetDataStatistics().compressed_data_size());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTableClient
