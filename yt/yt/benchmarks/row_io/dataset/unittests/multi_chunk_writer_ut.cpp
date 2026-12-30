#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/benchmarks/row_io/dataset/dataset.h>
#include <yt/yt/benchmarks/row_io/dataset/multi_chunk_writer.h>
#include <yt/yt/benchmarks/row_io/dataset/writer.h>

#include <yt/yt/ytlib/chunk_client/memory_writer.h>

#include <yt/yt/ytlib/table_client/schemaless_chunk_writer.h>

#include <yt/yt/client/table_client/comparator.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/value_consumer.h>

#include <yt/yt/library/formats/arrow_columnar_batch.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler.h>

namespace NYT::NRowIOBenchmark {
namespace {

using namespace NChunkClient;
using namespace NConcurrency;
using namespace NFormats;
using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

TEST(TMemoryChunkCollectorTest, OrderIsPreserved)
{
    auto queue = New<TActionQueue>("ReadbackTest");
    WaitFor(BIND([] {
        auto schema = New<TTableSchema>(std::vector<TColumnSchema>{
            TColumnSchema("value", EValueType::Int64),
        });
        auto source = New<TMemoryWriter>();
        auto sourceWriter = CreateWriter(schema, source, EOptimizeFor::Scan);
        auto collector = New<TMemoryChunkCollector>();
        auto writer = CreateMemoryMultiChunkWriter(
            schema,
            TNameTable::FromSchema(*schema),
            collector,
            /*desiredChunkSize*/ 1);
        for (int index = 0; index < 5; ++index) {
            auto cell = MakeUnversionedInt64Value(index);
            auto owningRow = TUnversionedOwningRow(TRange(&cell, 1));
            TUnversionedRow row = owningRow;
            if (!sourceWriter->Write(TRange(&row, 1))) {
                WaitFor(sourceWriter->GetReadyEvent())
                    .ThrowOnError();
            }
            if (!writer->Write(TRange(&row, 1))) {
                WaitFor(writer->GetReadyEvent())
                    .ThrowOnError();
            }
        }
        WaitFor(sourceWriter->Close())
            .ThrowOnError();
        auto chunks = collector->Finish(writer);
        EXPECT_GT(chunks.size(), 1u);
        ValidateOutput(schema, source, chunks, /*expectedRowCount*/ 5);
    }).AsyncVia(queue->GetInvoker()).Run())
        .ThrowOnError();
}

TEST(TMemoryChunkCollectorTest, EmptyInput)
{
    auto schema = New<TTableSchema>();
    auto collector = New<TMemoryChunkCollector>();
    auto writer = CreateMemoryMultiChunkWriter(schema, New<TNameTable>(), collector);
    EXPECT_TRUE(collector->Finish(writer).empty());
}

////////////////////////////////////////////////////////////////////////////////

class TMemoryChunkWriterUniquenessTest
    : public ::testing::Test
{
protected:
    const TMemoryChunkCollectorPtr Collector_ = New<TMemoryChunkCollector>();

    ISchemalessMultiChunkWriterPtr CreateWriter(bool uniqueKeys, i64 desiredChunkSize = 256_MB)
    {
        auto schema = New<TTableSchema>(
            std::vector{
                TColumnSchema("key", EValueType::Int64).SetSortOrder(ESortOrder::Ascending),
            },
            /*strict*/ true,
            uniqueKeys);
        return CreateMemoryMultiChunkWriter(
            schema,
            TNameTable::FromSchema(*schema),
            Collector_,
            desiredChunkSize);
    }

    void WriteKeys(
        const ISchemalessMultiChunkWriterPtr& writer,
        std::vector<ui64> keys,
        bool columnar)
    {
        auto rowCount = std::ssize(keys);
        auto storage = CreateArrowColumnStorage(
            writer->GetSchema()->Columns().front(),
            /*columnId*/ 0,
            rowCount);
        storage.Values = std::move(keys);
        std::vector<TArrowColumnStorage> columns;
        columns.push_back(std::move(storage));
        auto batch = CreateArrowRowBatch(
            std::move(columns),
            std::vector<i64>(rowCount, 1 + sizeof(i64)),
            /*maxValueWeight*/ sizeof(i64));
        auto* columnarWriter = dynamic_cast<IColumnarUnversionedWriter*>(writer.Get());
        YT_VERIFY(columnarWriter);

        bool ready = columnar
            ? columnarWriter->Write(batch)
            : writer->Write(batch->MaterializeRows());
        if (!ready) {
            WaitFor(writer->GetReadyEvent())
                .ThrowOnError();
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_PI(TMemoryChunkWriterUniquenessTest, RejectsDuplicatesWithinBatch, ::testing::Bool(), bool)
{
    auto writer = CreateWriter(/*uniqueKeys*/ true);
    EXPECT_THROW_WITH_SUBSTRING(WriteKeys(writer, {1, 1}, GetParam()), "Duplicate key");
    EXPECT_THROW_WITH_SUBSTRING(Collector_->Finish(writer), "Duplicate key");
}

TEST_PI(TMemoryChunkWriterUniquenessTest, RejectsDuplicatesAcrossChunks, ::testing::Bool(), bool)
{
    for (bool columnar : {false, true}) {
        auto writer = CreateWriter(/*uniqueKeys*/ true, /*desiredChunkSize*/ 1);
        WriteKeys(writer, {1}, GetParam());
        ASSERT_EQ(1u, writer->GetWrittenChunkSpecs().size());
        EXPECT_THROW_WITH_SUBSTRING(WriteKeys(writer, {1}, columnar), "Duplicate key");
        EXPECT_THROW_WITH_SUBSTRING(Collector_->Finish(writer), "Duplicate key");
    }
}

TEST_PI(TMemoryChunkWriterUniquenessTest, AcceptsKeysAccordingToSchema, ::testing::Bool(), bool)
{
    for (bool uniqueKeys : {false, true}) {
        auto writer = CreateWriter(uniqueKeys);
        auto keys = uniqueKeys ? std::vector<ui64>{1, 2} : std::vector<ui64>{1, 1};
        WriteKeys(writer, std::move(keys), GetParam());
        EXPECT_EQ(1u, Collector_->Finish(writer).size());
        EXPECT_EQ(2, writer->GetDataStatistics().row_count());
    }
}

////////////////////////////////////////////////////////////////////////////////

class TColumnarValueConsumerTest
    : public ::testing::Test
{ };

////////////////////////////////////////////////////////////////////////////////

TEST_PI(
    TColumnarValueConsumerTest,
    RejectsTypeConversions,
    ::testing::Values(
        &TTypeConversionConfig::EnableTypeConversion,
        &TTypeConversionConfig::EnableStringToAllConversion,
        &TTypeConversionConfig::EnableAllToStringConversion,
        &TTypeConversionConfig::EnableIntegralTypeConversion,
        &TTypeConversionConfig::EnableIntegralToDoubleConversion),
    bool TTypeConversionConfig::*)
{
    auto config = New<TTypeConversionConfig>();
    config->EnableIntegralTypeConversion = false;
    config.Get()->*GetParam() = true;

    auto schema = New<TTableSchema>();
    auto collector = New<TMemoryChunkCollector>();
    auto writer = CreateMemoryMultiChunkWriter(schema, New<TNameTable>(), collector);
    TWritingValueConsumer consumer(writer, config);
    EXPECT_THROW_WITH_SUBSTRING(
        consumer.Write(/*batch*/ nullptr),
        "Type conversion is not supported for columnar writes");
    EXPECT_TRUE(collector->Finish(writer).empty());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NRowIOBenchmark
