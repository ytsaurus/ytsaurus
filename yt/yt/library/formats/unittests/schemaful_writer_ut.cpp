#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/library/formats/format.h>

#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/versioned_writer.h>

#include <yt/yt/core/concurrency/async_stream_helpers.h>
#include <yt/yt/core/concurrency/async_stream_pipe.h>

#include <yt/yt/core/misc/blob_output.h>

namespace NYT::NFormats {
namespace {

using namespace NConcurrency;
using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

template <class TRow, class TCreateWriter>
void CheckRowBufferFlush(
    TRange<TRow> rows,
    const TTableSchemaPtr& schema,
    TCreateWriter createWriter)
{
    for (auto formatType : {EFormatType::Yson, EFormatType::Json}) {
        TFormat format(formatType);
        auto pipe = New<TAsyncStreamPipe>();
        auto writer = createWriter(format, schema, pipe);
        EXPECT_FALSE(writer->Write(rows));
        auto closeEvent = writer->Close();

        TBlobOutput expected;
        auto referenceWriter = createWriter(format, schema, CreateAsyncAdapter(&expected));
        for (auto blockRows : {rows.Slice(0, 3), rows.Slice(3, 4)}) {
            for (auto row : blockRows) {
                ASSERT_TRUE(referenceWriter->Write({row}));
            }

            EXPECT_FALSE(closeEvent.IsSet());
            auto block = pipe->Read();
            ASSERT_TRUE(block.IsSet());
            EXPECT_TRUE(TRef::AreBitwiseEqual(block.GetOrCrash().ValueOrThrow(), expected.Flush()));
        }
        ASSERT_TRUE(closeEvent.IsSet());
        closeEvent.GetOrCrash().ThrowOnError();
        referenceWriter->Close().GetOrCrash().ThrowOnError();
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

    CheckRowBufferFlush(TRange(unversionedRows), schema, CreateSchemafulWriterForFormat);
    CheckRowBufferFlush(TRange(versionedRows), schema, CreateVersionedWriterForFormat);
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
        return std::pair(rowBuffer->CaptureRow({payloadValue, readingValue}), builder.FinishRow());
    };

    auto [largeRow, largeVersionedRow] = makeRows(std::string(1_MB, 'x'), 0.0);
    auto [invalidRow, invalidVersionedRow] = makeRows("", std::numeric_limits<double>::infinity());

    auto checkWriter = [&] (auto createWriter, auto large, auto invalid) {
        auto pipe = New<TAsyncStreamPipe>();
        auto writer = createWriter(TFormat(EFormatType::Json), schema, pipe);
        EXPECT_FALSE(writer->Write({large, large, invalid}));
        auto readyEvent = writer->GetReadyEvent();
        auto closeEvent = writer->Close();

        for (int index = 0; index < 2; ++index) {
            EXPECT_FALSE(readyEvent.IsSet());
            EXPECT_FALSE(closeEvent.IsSet());
            auto block = pipe->Read();
            ASSERT_TRUE(block.IsSet());
            block.GetOrCrash().ThrowOnError();
        }

        ASSERT_TRUE(readyEvent.IsSet());
        ASSERT_TRUE(closeEvent.IsSet());
        EXPECT_THROW_WITH_SUBSTRING(readyEvent.GetOrCrash().ThrowOnError(), "Unexpected NaN or infinity");
        EXPECT_THROW_WITH_SUBSTRING(closeEvent.GetOrCrash().ThrowOnError(), "Unexpected NaN or infinity");
    };

    checkWriter(CreateSchemafulWriterForFormat, largeRow, invalidRow);
    checkWriter(CreateVersionedWriterForFormat, largeVersionedRow, invalidVersionedRow);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFormats
