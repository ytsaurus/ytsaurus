#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/library/formats/format.h>

#include <yt/yt/client/formats/format_writer.h>
#include <yt/yt/client/formats/schemaful_writer.h>

#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/versioned_row.h>

#include <yt/yt/core/concurrency/async_stream_helpers.h>
#include <yt/yt/core/concurrency/async_stream_pipe.h>

#include <yt/yt/core/misc/blob_output.h>

#include <yt/yt/core/yson/writer.h>

#include <yt/yt/core/ytree/helpers.h>

#include <library/cpp/yt/memory/weak_ptr.h>

namespace NYT::NFormats {
namespace {

using namespace NConcurrency;
using namespace NTableClient;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

class TDelayedOutputStream
    : public IAsyncOutputStream
{
public:
    int WriteCount = 0;

    TFuture<void> Write(const TSharedRef& block) override
    {
        EXPECT_FALSE(PendingWrite_);
        ++WriteCount;
        BlockHolder_ = MakeWeak(block.GetHolder());
        PendingWrite_ = NewPromise<void>();
        return PendingWrite_;
    }

    TFuture<void> Close() override
    {
        ADD_FAILURE() << "The format writer must leave the underlying stream open";
        return OKFuture;
    }

    TFuture<void> GetPendingWrite() const
    {
        return PendingWrite_;
    }

    void CompleteWrite(const TError& error = {})
    {
        auto promise = std::exchange(PendingWrite_, TPromise<void>());
        ASSERT_TRUE(promise);
        EXPECT_TRUE(BlockHolder_.Lock());
        promise.Set(error);
    }

private:
    TWeakPtr<TSharedRangeHolder> BlockHolder_;
    TPromise<void> PendingWrite_;
};

class TCountingEncoder
    : public IFormatEncoder<TUnversionedRow>
{
public:
    TCountingEncoder(TBlobOutput* output, int* rowCount)
        : Output_(output)
        , RowCount_(rowCount)
    { }

    ssize_t Write(TRange<TUnversionedRow> rows, ssize_t startIndex, i64 byteLimit) override
    {
        EXPECT_EQ(3, std::ssize(rows));
        EXPECT_EQ(*RowCount_, startIndex);
        EXPECT_EQ(RowBufferFlushThreshold, byteLimit);

        // Stop after one row even if the buffer is below the limit.
        ++*RowCount_;
        Output_->Write(rows[startIndex][0].AsStringBuf());
        return 1;
    }

    void Finish() override
    { }

private:
    TBlobOutput* const Output_;
    int* const RowCount_;
};

ISchemafulFormatWriterPtr CreateCountingWriter(IAsyncOutputStreamPtr stream, int* rowCount)
{
    return CreateAsyncFormatWriter<TUnversionedRow>(std::move(stream), [&] (TBlobOutput* output) {
        return std::make_unique<TCountingEncoder>(output, rowCount);
    });
}

TSharedRange<TUnversionedRow> MakeRows(int valueLength = 1)
{
    auto buffer = New<TRowBuffer>();
    auto row = buffer->CaptureRow({MakeUnversionedStringValue(std::string(valueLength, 'x'))});
    return MakeSharedRange(std::vector<TUnversionedRow>(3, row), std::move(buffer));
}

TEST(TSchemafulWriterTest, BackpressureStopsSerialization)
{
    auto stream = New<TDelayedOutputStream>();
    int rowCount = 0;
    auto writer = CreateCountingWriter(stream, &rowCount);
    auto rows = MakeRows();
    auto holder = MakeWeak(rows.GetHolder());
    auto write = writer->WriteRows(std::move(rows));

    for (int count = 1; count <= 3; ++count) {
        EXPECT_FALSE(write.IsSet());
        EXPECT_TRUE(holder.Lock());
        EXPECT_EQ(count, rowCount);
        EXPECT_EQ(count, stream->WriteCount);
        stream->CompleteWrite();
    }

    ASSERT_TRUE(write.IsSetOK());
    EXPECT_FALSE(holder.Lock());
    EXPECT_TRUE(writer->Close().IsSetOK());
}

TEST(TSchemafulWriterDeathTest, OverlappingOperations)
{
    auto stream = New<TDelayedOutputStream>();
    int rowCount = 0;
    auto writer = CreateCountingWriter(stream, &rowCount);
    auto write = writer->WriteRows(MakeRows());
    ASSERT_FALSE(write.IsSet());

    EXPECT_DEATH({ auto _ = writer->WriteRows({}); }, "IsSet");
    EXPECT_DEATH({ auto _ = writer->Close(); }, "IsSet");

    stream->CompleteWrite(TError("Failed to write first block"));
    ASSERT_TRUE(write.IsSet());
}

TEST(TSchemafulWriterDeathTest, WriteAfterClose)
{
    auto stream = New<TDelayedOutputStream>();
    int rowCount = 0;
    auto writer = CreateCountingWriter(stream, &rowCount);
    ASSERT_TRUE(writer->Close().IsSetOK());

    EXPECT_DEATH({ auto _ = writer->WriteRows({}); }, "Closed_");
}

TEST(TSchemafulWriterTest, FirstWriteFailureStopsSerialization)
{
    auto stream = New<TDelayedOutputStream>();
    int rowCount = 0;
    auto writer = CreateCountingWriter(stream, &rowCount);
    auto write = writer->WriteRows(MakeRows());
    stream->CompleteWrite(TError("Failed to write first block"));

    ASSERT_TRUE(write.IsSet());
    EXPECT_EQ(1, rowCount);
    EXPECT_EQ(1, stream->WriteCount);
    for (const auto& result : {write, writer->WriteRows({}), writer->Close()}) {
        ASSERT_TRUE(result.IsSet());
        EXPECT_THROW_WITH_SUBSTRING(result.GetOrCrash().ThrowOnError(), "Failed to write first block");
    }
}

TEST(TSchemafulWriterTest, CancelWrite)
{
    auto stream = New<TDelayedOutputStream>();
    int rowCount = 0;
    auto writer = CreateCountingWriter(stream, &rowCount);
    auto write = writer->WriteRows(MakeRows());
    auto streamWrite = stream->GetPendingWrite();
    ASSERT_TRUE(streamWrite);
    ASSERT_FALSE(streamWrite.IsSet());

    ASSERT_TRUE(write.Cancel(TError("Canceled by test")));

    ASSERT_TRUE(streamWrite.IsSet());
    EXPECT_EQ(NYT::EErrorCode::Canceled, streamWrite.GetOrCrash().GetCode());
    ASSERT_TRUE(write.IsSet());
    EXPECT_FALSE(write.GetOrCrash().IsOK());
    EXPECT_EQ(1, rowCount);
    EXPECT_EQ(1, stream->WriteCount);
}

////////////////////////////////////////////////////////////////////////////////

TEST(TSchemafulEncoderTest, ResumeAfterOversizedRow)
{
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::String)});
    auto buffer = New<TRowBuffer>();
    std::vector<TUnversionedRow> rows = {
        buffer->CaptureRow({MakeUnversionedStringValue("first")}),
        buffer->CaptureRow({MakeUnversionedStringValue("second")}),
        buffer->CaptureRow({MakeUnversionedStringValue("third")}),
    };

    TBlobOutput output;
    TSchemafulEncoder encoder(
        &output,
        std::move(schema),
        std::make_unique<NYson::TBufferedYsonWriter>(
            &output,
            NYson::EYsonFormat::Text,
            NYson::EYsonType::ListFragment));

    EXPECT_EQ(1, encoder.Write(rows, /*startIndex*/ 0, /*byteLimit*/ 1));
    auto first = output.Flush();
    EXPECT_EQ(R"({"value"="first";};)" "\n", first.ToStringBuf());

    EXPECT_EQ(2, encoder.Write(rows, /*startIndex*/ 1, /*byteLimit*/ 1_KB));
    encoder.Finish();
    auto tail = output.Flush();
    EXPECT_EQ(R"({"value"="second";};)" "\n" R"({"value"="third";};)" "\n", tail.ToStringBuf());
}

TEST(TSchemafulWriterTest, SchemafulDsvHeaderAndRows)
{
    auto attributes = CreateEphemeralAttributes();
    attributes->Set("columns", std::vector<std::string>{"value"});
    attributes->Set("enable_column_names_header", true);
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::String)});
    auto pipe = New<TAsyncStreamPipe>();
    auto writer = CreateSchemafulWriterForFormat(TFormat(EFormatType::SchemafulDsv, attributes.Get()), schema, pipe);

    auto header = writer->WriteRows({});
    EXPECT_FALSE(header.IsSet());
    auto headerBlock = pipe->Read();
    ASSERT_TRUE(headerBlock.IsSet());
    EXPECT_EQ("value\n", headerBlock.GetOrCrash().ValueOrThrow().ToStringBuf());
    ASSERT_TRUE(header.IsSetOK());

    auto rows = MakeRows(1_MB);
    auto write = writer->WriteRows(rows);
    for (const auto& row : rows) {
        EXPECT_FALSE(write.IsSet());
        auto block = pipe->Read();
        ASSERT_TRUE(block.IsSet());
        const auto& data = block.GetOrCrash().ValueOrThrow();
        EXPECT_EQ(data.Size(), row[0].Length + 1);
        EXPECT_EQ(data.ToStringBuf().back(), '\n');
    }
    ASSERT_TRUE(write.IsSetOK());
    EXPECT_TRUE(writer->Close().IsSetOK());
}

TEST(TSchemafulWriterTest, SchemafulDsvConsumesSkippedRows)
{
    auto attributes = CreateEphemeralAttributes();
    attributes->Set("columns", std::vector<std::string>{"value"});
    attributes->Set("missing_value_mode", "skip_row");
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::String)});
    auto stream = New<TDelayedOutputStream>();
    auto writer = CreateSchemafulWriterForFormat(TFormat(EFormatType::SchemafulDsv, attributes.Get()), schema, stream);

    auto buffer = New<TRowBuffer>();
    auto missing = buffer->CaptureRow({MakeUnversionedNullValue()});
    auto large = buffer->CaptureRow({MakeUnversionedStringValue(std::string(1_MB, 'x'))});
    auto rows = MakeSharedRange(std::vector<TUnversionedRow>{missing, large, missing}, std::move(buffer));
    auto write = writer->WriteRows(std::move(rows));
    EXPECT_FALSE(write.IsSet());
    stream->CompleteWrite();

    ASSERT_TRUE(write.IsSetOK());
    EXPECT_TRUE(writer->Close().IsSetOK());
    EXPECT_EQ(1, stream->WriteCount);
}

TEST(TSchemafulWriterTest, WebJsonClosesAfterLastRow)
{
    auto attributes = CreateEphemeralAttributes();
    attributes->Set("field_weight_limit", 1_MB);
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("payload", EValueType::String),
        TColumnSchema("value", EValueType::String),
    });
    auto pipe = New<TAsyncStreamPipe>();
    auto writer = CreateSchemafulWriterForFormat(TFormat(EFormatType::WebJson, attributes.Get()), schema, pipe);
    auto rowBuffer = New<TRowBuffer>();
    std::string payload(1_MB, 'x');
    auto large = rowBuffer->CaptureRow({MakeUnversionedStringValue(payload, /*id*/ 0)});
    auto small = rowBuffer->CaptureRow({MakeUnversionedStringValue("abc", /*id*/ 1)});
    auto write = writer->WriteRows(MakeSharedRange(std::vector<TUnversionedRow>{large, small}, std::move(rowBuffer)));

    EXPECT_FALSE(write.IsSet());
    auto first = pipe->Read();
    ASSERT_TRUE(first.IsSet());
    EXPECT_FALSE(write.IsSet());
    auto tail = pipe->Read();
    ASSERT_TRUE(tail.IsSet());
    ASSERT_TRUE(write.IsSetOK());

    auto close = writer->Close();
    writer.Reset();
    EXPECT_FALSE(close.IsSet());
    auto footer = pipe->Read();
    ASSERT_TRUE(footer.IsSet());
    EXPECT_TRUE(close.IsSetOK());

    std::string result(first.GetOrCrash().ValueOrThrow().ToStringBuf());
    result += tail.GetOrCrash().ValueOrThrow().ToStringBuf();
    result += footer.GetOrCrash().ValueOrThrow().ToStringBuf();
    EXPECT_EQ(
        R"({"rows":[{"payload":{"$type":"string","$value":")" + payload +
        R"("}},{"value":{"$type":"string","$value":"abc"}}],)"
        R"("incomplete_columns":"false","incomplete_all_column_names":"false","all_column_names":["payload","value"]})",
        result);
}

TEST(TSchemafulWriterTest, WebJsonCloseFailure)
{
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::String)});
    auto stream = New<TDelayedOutputStream>();
    auto writer = CreateSchemafulWriterForFormat(TFormat(EFormatType::WebJson), schema, stream);

    auto close = writer->Close();
    ASSERT_FALSE(close.IsSet());
    EXPECT_EQ(close, writer->Close());
    stream->CompleteWrite(TError("Failed to write WebJSON footer"));

    ASSERT_TRUE(close.IsSet());
    EXPECT_THROW_WITH_SUBSTRING(close.GetOrCrash().ThrowOnError(), "Failed to write WebJSON footer");
    EXPECT_EQ(close, writer->Close());
    EXPECT_EQ(1, stream->WriteCount);
}

////////////////////////////////////////////////////////////////////////////////

template <class TRow, class TCreateWriter>
void CheckRowBufferFlush(
    TSharedRange<TRow> rows,
    const TTableSchemaPtr& schema,
    TCreateWriter createWriter)
{
    for (auto formatType : {EFormatType::Yson, EFormatType::Json}) {
        TFormat format(formatType);
        auto pipe = New<TAsyncStreamPipe>();
        auto writer = createWriter(format, schema, pipe);
        auto writeEvent = writer->WriteRows(rows);

        TBlobOutput expected;
        auto referenceWriter = createWriter(format, schema, CreateAsyncAdapter(&expected));
        for (auto blockRows : {rows.Slice(0, 3), rows.Slice(3, 4)}) {
            for (int index = 0; index < std::ssize(blockRows); ++index) {
                ASSERT_TRUE(referenceWriter->WriteRows(blockRows.Slice(index, index + 1)).IsSetOK());
            }

            EXPECT_FALSE(writeEvent.IsSet());
            auto block = pipe->Read();
            ASSERT_TRUE(block.IsSet());
            EXPECT_TRUE(TRef::AreBitwiseEqual(block.GetOrCrash().ValueOrThrow(), expected.Flush()));
        }
        ASSERT_TRUE(writeEvent.IsSetOK());
        writer->Close().GetOrCrash().ThrowOnError();
        referenceWriter->Close().GetOrCrash().ThrowOnError();

        auto stream = New<TDelayedOutputStream>();
        auto failingWriter = createWriter(format, schema, stream);
        auto write = failingWriter->WriteRows(rows);
        stream->CompleteWrite(TError("Failed to write first block"));
        ASSERT_TRUE(write.IsSet());
        EXPECT_EQ(1, stream->WriteCount);
        for (const auto& result : {write, failingWriter->Close()}) {
            ASSERT_TRUE(result.IsSet());
            EXPECT_THROW_WITH_SUBSTRING(result.GetOrCrash().ThrowOnError(), "Failed to write first block");
        }
    }
}

TEST(TSchemafulWriterTest, FlushWithinWrite)
{
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::String)});
    auto rowBuffer = New<TRowBuffer>();
    TVersionedRowBuilder versionedBuilder(rowBuffer);
    std::vector<TUnversionedRow> unversionedRows;
    std::vector<TVersionedRow> versionedRows;
    for (char ch : {'a', 'b', 'c', 'd'}) {
        std::string value(300_KB, ch);
        unversionedRows.push_back(rowBuffer->CaptureRow({MakeUnversionedStringValue(value)}));
        versionedBuilder.AddValue(MakeVersionedStringValue(value, MinTimestamp));
        versionedRows.push_back(versionedBuilder.FinishRow());
    }

    CheckRowBufferFlush(
        MakeSharedRange(std::move(unversionedRows), rowBuffer),
        schema,
        CreateSchemafulWriterForFormat);
    CheckRowBufferFlush(
        MakeSharedRange(std::move(versionedRows), std::move(rowBuffer)),
        schema,
        CreateVersionedWriterForFormat);
}

TEST(TSchemafulWriterTest, FlushDependsOnEncodedSize)
{
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::String)});
    auto rowBuffer = New<TRowBuffer>();
    // JSON escaping doubles the payload size from 512 KiB to 1 MiB.
    auto row = rowBuffer->CaptureRow({MakeUnversionedStringValue(std::string(1_KB, '\n'))});
    auto rows = MakeSharedRange(std::vector<TUnversionedRow>(512, row), std::move(rowBuffer));
    auto pipe = New<TAsyncStreamPipe>();
    auto writer = CreateSchemafulWriterForFormat(TFormat(EFormatType::Json), schema, pipe);

    auto write = writer->WriteRows(std::move(rows));
    auto first = pipe->Read();
    ASSERT_TRUE(first.IsSet());
    EXPECT_GT(first.GetOrCrash().ValueOrThrow().Size(), RowBufferFlushThreshold);
    EXPECT_FALSE(write.IsSet());
    auto tail = pipe->Read();
    ASSERT_TRUE(tail.IsSet());
    EXPECT_GT(tail.GetOrCrash().ValueOrThrow().Size(), 0u);
    ASSERT_TRUE(write.IsSetOK());
    EXPECT_TRUE(writer->Close().IsSetOK());
}

TEST(TSchemafulWriterTest, SerializationErrorAfterFlush)
{
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("payload", EValueType::String),
        TColumnSchema("reading", EValueType::Double),
    });
    auto rowBuffer = New<TRowBuffer>();
    auto makeRows = [&] (TStringBuf payload, double reading) {
        auto payloadValue = MakeUnversionedStringValue(payload);
        auto readingValue = MakeUnversionedDoubleValue(reading, /*id*/ 1);
        TVersionedRowBuilder builder(rowBuffer);
        builder.AddValue(MakeVersionedValue(payloadValue, MinTimestamp));
        builder.AddValue(MakeVersionedValue(readingValue, MinTimestamp));
        return std::pair<TUnversionedRow, TVersionedRow>(
            rowBuffer->CaptureRow({payloadValue, readingValue}),
            builder.FinishRow());
    };

    auto [largeRow, largeVersionedRow] = makeRows(std::string(1_MB, 'x'), 0.0);
    auto [invalidRow, invalidVersionedRow] = makeRows("", std::numeric_limits<double>::infinity());

    auto checkWriter = [&] (auto createWriter, auto large, auto invalid) {
        auto pipe = New<TAsyncStreamPipe>();
        auto writer = createWriter(TFormat(EFormatType::Json), schema, pipe);
        auto writeEvent = writer->WriteRows(MakeSharedRange(std::vector{large, large, invalid}, rowBuffer));

        for (int index = 0; index < 2; ++index) {
            EXPECT_FALSE(writeEvent.IsSet());
            auto block = pipe->Read();
            ASSERT_TRUE(block.IsSet());
            block.GetOrCrash().ThrowOnError();
        }

        ASSERT_TRUE(writeEvent.IsSet());
        auto closeEvent = writer->Close();
        ASSERT_TRUE(closeEvent.IsSet());
        EXPECT_THROW_WITH_SUBSTRING(writeEvent.GetOrCrash().ThrowOnError(), "Unexpected NaN or infinity");
        EXPECT_THROW_WITH_SUBSTRING(closeEvent.GetOrCrash().ThrowOnError(), "Unexpected NaN or infinity");
    };

    checkWriter(CreateSchemafulWriterForFormat, largeRow, invalidRow);
    checkWriter(CreateVersionedWriterForFormat, largeVersionedRow, invalidVersionedRow);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFormats
