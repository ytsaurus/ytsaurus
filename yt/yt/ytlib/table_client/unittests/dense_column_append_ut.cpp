#include <yt/yt/ytlib/table_chunk_format/boolean_column_writer.h>
#include <yt/yt/ytlib/table_chunk_format/data_block_writer.h>
#include <yt/yt/ytlib/table_chunk_format/floating_point_column_writer.h>
#include <yt/yt/ytlib/table_chunk_format/integer_column_writer.h>

#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/row_batch.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/core/compression/codec.h>

#include <yt/yt/core/test_framework/framework.h>

#include <bit>

namespace NYT::NTableClient {
namespace {

using namespace NCompression;
using namespace NTableChunkFormat;

////////////////////////////////////////////////////////////////////////////////

class TDenseColumnAppendTest
    : public ::testing::TestWithParam<ESimpleLogicalValueType>
{
protected:
    std::unique_ptr<IValueColumnWriter> CreateWriter(TDataBlockWriter* block, int maxValueCount)
    {
        switch (GetParam()) {
            case ESimpleLogicalValueType::Int64:
                return CreateUnversionedInt64ColumnWriter(
                    /*columnIndex*/ 0,
                    block,
                    /*memoryUsageTracker*/ {},
                    maxValueCount);

            case ESimpleLogicalValueType::Uint64:
                return CreateUnversionedUint64ColumnWriter(
                    /*columnIndex*/ 0,
                    block,
                    /*memoryUsageTracker*/ {},
                    maxValueCount);

            case ESimpleLogicalValueType::Float:
                return CreateUnversionedFloatingPointColumnWriter<float>(
                    /*columnIndex*/ 0,
                    block,
                    /*memoryUsageTracker*/ {},
                    maxValueCount);

            case ESimpleLogicalValueType::Double:
                return CreateUnversionedFloatingPointColumnWriter<double>(
                    /*columnIndex*/ 0,
                    block,
                    /*memoryUsageTracker*/ {},
                    maxValueCount);

            case ESimpleLogicalValueType::Boolean:
                return CreateUnversionedBooleanColumnWriter(
                    /*columnIndex*/ 0,
                    block,
                    /*memoryUsageTracker*/ {});

            default:
                YT_ABORT();
        }
    }

    void CheckAlternativeLayouts(IUnversionedColumnarRowBatch::TColumn column)
    {
        if (GetParam() == ESimpleLogicalValueType::Int64 ||
            GetParam() == ESimpleLogicalValueType::Uint64)
        {
            auto checkIntegerLayout = [&] <class TStored> () {
                auto source = column.GetTypedValues<ui64>();
                std::vector<TStored> storage(source.Begin(), source.End());
                auto typedColumn = column;
                typedColumn.Values->BitWidth = sizeof(TStored) * 8;
                typedColumn.Values->Data = TRef(storage.data(), storage.size() * sizeof(TStored));
                typedColumn.Values->BaseValue = 123;
                for (bool zigZag : {false, true}) {
                    typedColumn.Values->ZigZagEncoded = zigZag;
                    CheckWrites(typedColumn, /*limit*/ 63);
                }
            };
            checkIntegerLayout.operator()<ui8>();
            checkIntegerLayout.operator()<ui16>();
            checkIntegerLayout.operator()<ui32>();
            checkIntegerLayout.operator()<ui64>();
        } else if (GetParam() != ESimpleLogicalValueType::Boolean) {
            column.Values->BitWidth = 32;
            CheckWrites(column, /*limit*/ 63);
        }
    }

    void CheckWrites(const IUnversionedColumnarRowBatch::TColumn& column, int limit)
    {
        TDataBlockWriter expectedBlock(/*enableSegmentMetaInBlocks*/ true);
        TDataBlockWriter actualBlock(/*enableSegmentMetaInBlocks*/ true);
        auto expected = CreateWriter(&expectedBlock, limit);
        auto actual = CreateWriter(&actualBlock, limit);
        std::vector<TUnversionedOwningRow> owners;
        std::vector<TUnversionedRow> rows;
        for (int index = 0; index < column.ValueCount; ++index) {
            auto value = ReadColumnarValue(column, index);
            owners.emplace_back(TRange(&value, 1));
            rows.push_back(owners.back());
        }
        int startIndex = 3;
        for (int count : {0, 1, 2, 63, 64, 65, 3, 99}) {
            auto range = TRange(rows).Slice(startIndex, startIndex + count);
            expected->WriteUnversionedValues(range);
            if (count == 2 || count == 3) {
                actual->WriteUnversionedValues(range);
            } else {
                int callbackIndex = startIndex;
                actual->WriteColumnarValues(
                    column,
                    startIndex,
                    count,
                    [&] (TUnversionedValue value) {
                        const auto& reference = rows[callbackIndex++][0];
                        EXPECT_EQ(reference.Type, value.Type);
                        EXPECT_EQ(reference.Data.Uint64, value.Data.Uint64);
                        EXPECT_EQ(reference.Id, value.Id);
                    });
                EXPECT_EQ(startIndex + count, callbackIndex);
            }
            startIndex += count;
        }
        auto expectedData = GetCodec(ECodec::None)->Compress(
            expectedBlock.DumpBlock(/*blockIndex*/ 0, /*currentRowCount*/ startIndex - 3).Data);
        auto actualData = GetCodec(ECodec::None)->Compress(
            actualBlock.DumpBlock(/*blockIndex*/ 0, /*currentRowCount*/ startIndex - 3).Data);
        EXPECT_EQ(expectedData.ToStringBuf(), actualData.ToStringBuf());
        EXPECT_EQ(
            expected->ColumnMeta().SerializeAsString(),
            actual->ColumnMeta().SerializeAsString());
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_P(TDenseColumnAppendTest, MatchesScalarBytesAndSegmentBoundaries)
{
    std::vector<ui64> data(320);
    std::vector<ui64> nulls(5, 0x8010204081020408ULL);
    for (int index = 0; index < std::ssize(data); ++index) {
        data[index] = index % 5 == 0 ? std::numeric_limits<ui64>::max() : index / 3;
    }
    data[64] = ui64{1} << 63;
    data[128] = std::numeric_limits<i64>::max();
    if (GetParam() == ESimpleLogicalValueType::Float ||
        GetParam() == ESimpleLogicalValueType::Double)
    {
        for (int index = 0; index < std::ssize(data); ++index) {
            constexpr double Values[] = {
                -0.0,
                0.0,
                -1.5,
                1.25,
                std::numeric_limits<double>::infinity(),
                -std::numeric_limits<double>::infinity(),
                std::numeric_limits<double>::quiet_NaN(),
            };
            data[index] = std::bit_cast<ui64>(Values[index % std::size(Values)]);
        }
    }
    IUnversionedColumnarRowBatch::TColumn column{
        .StartIndex = 5,
        .ValueCount = 300,
        .Type = SimpleLogicalType(GetParam()),
        .Values = IUnversionedColumnarRowBatch::TValueBuffer{
            .BitWidth = GetParam() == ESimpleLogicalValueType::Boolean ? 1 : 64,
            .Data = TRef(data.data(), data.size() * sizeof(ui64)),
        },
    };
    for (int limit : {7, 63, 64, 65, 400}) {
        CheckWrites(column, limit);
        column.NullBitmap = IUnversionedColumnarRowBatch::TBitmap{
            .Data = TRef(nulls.data(), nulls.size() * sizeof(ui64)),
        };
        CheckWrites(column, limit);
        column.NullBitmap.reset();
    }
    CheckAlternativeLayouts(column);
    column.Values.reset();
    CheckWrites(column, /*limit*/ 63);
}

INSTANTIATE_TEST_SUITE_P(
    TDenseColumnAppendTest,
    TDenseColumnAppendTest,
    ::testing::Values(
        ESimpleLogicalValueType::Int64,
        ESimpleLogicalValueType::Uint64,
        ESimpleLogicalValueType::Float,
        ESimpleLogicalValueType::Double,
        ESimpleLogicalValueType::Boolean));

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTableClient
