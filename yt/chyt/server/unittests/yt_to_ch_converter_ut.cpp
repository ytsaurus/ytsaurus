#include <yt/yt/core/test_framework/framework.h>

#include <yt/chyt/server/ch_to_yt_converter.h>
#include <yt/chyt/server/config.h>
#include <yt/chyt/server/conversion.h>
#include <yt/chyt/server/custom_data_types.h>
#include <yt/chyt/server/helpers.h>
#include <yt/chyt/server/private.h>
#include <yt/chyt/server/yt_to_ch_column_converter.h>

#include <yt/yt/ytlib/table_chunk_format/column_reader.h>
#include <yt/yt/ytlib/table_chunk_format/column_reader_detail.h>
#include <yt/yt/ytlib/table_chunk_format/column_writer.h>
#include <yt/yt/ytlib/table_chunk_format/data_block_writer.h>

#include <yt/yt/ytlib/table_client/helpers.h>

#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/validate_logical_type.h>

#include <yt/yt/library/clickhouse_functions/unescaped_yson.h>

#include <yt/yt/library/decimal/decimal.h>

#include <yt/yt/library/tz_types/tz_types.h>

#include <yt/yt/core/misc/bit_packed_unsigned_vector.h>

#include <yt/yt/core/yson/string.h>

#include <yt/yt/core/ytree/convert.h>

#include <library/cpp/yt/coding/zig_zag.h>

#include <library/cpp/yt/string/stream.h>

#include <library/cpp/iterator/functools.h>

#include <Columns/ColumnAggregateFunction.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/IColumn.h>

#include <Common/DateLUT.h>

#include <Core/Field.h>
#include <Core/Types.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeInterval.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/IDataType.h>

#include <util/system/env.h>

namespace NYT::NClickHouseServer {
namespace {

using namespace NDecimal;
using namespace NLogging;
using namespace NTableChunkFormat;
using namespace NTableClient;
using namespace NYson;
using namespace NYTree;

TLogger Logger("Test");

////////////////////////////////////////////////////////////////////////////////

TEST(TExtendedYsonWriterTest, UnescapedStrings)
{
    const std::string value = "a\t\x01\"\\\n\r";
    const std::string expected = "\"a\t\x01\\\"\\\\\\n\\r\"";
    for (auto format : {EExtendedYsonFormat::UnescapedText, EExtendedYsonFormat::UnescapedPretty}) {
        EXPECT_EQ(expected, std::string(ConvertToYsonStringExtendedFormat(ConvertToYsonString(value), format).AsStringBuf()));
    }
}

TEST(TExtendedYsonWriterTest, RawParsingAndPassThrough)
{
    for (bool enableRaw : {false, true}) {
        std::string result;
        TStdStringOutput output(result);
        TExtendedYsonWriter writer(&output, EExtendedYsonFormat::UnescapedText, EYsonType::Node, enableRaw);
        writer.OnRaw(TStringBuf("<a=1>[\"\\x01\";]"));
        writer.Flush();
        EXPECT_EQ(enableRaw ? "<a=1>[\"\\x01\";]" : "<\"a\"=1;>[\"\x01\";]", result);
    }
}

TEST(TExtendedYsonWriterTest, ReuseAfterFlush)
{
    std::string result;
    TStdStringOutput output(result);
    TExtendedYsonWriter writer(&output, EExtendedYsonFormat::UnescapedText, EYsonType::ListFragment);
    for (const auto& value : {std::string("x"), std::string(300, 'y'), std::string("z")}) {
        result.clear();
        writer.OnListItem();
        writer.OnStringScalar(value);
        writer.Flush();
        EXPECT_EQ("\"" + value + "\";\n", result);
    }
}

////////////////////////////////////////////////////////////////////////////////

void AppendVector(std::vector<TString>& lhs, std::vector<TString>& rhs)
{
    lhs.insert(lhs.end(), rhs.begin(), rhs.end());
}

void ValidateTypeEquality(const DB::DataTypePtr& actualType, const DB::DataTypePtr& expectedType)
{
    ASSERT_NE(actualType, nullptr);
    ASSERT_NE(expectedType, nullptr);
    ASSERT_EQ(actualType->getName(), expectedType->getName());
    ASSERT_TRUE(actualType->equals(*expectedType));
}

////////////////////////////////////////////////////////////////////////////////

//! Empty string stands for ConsumeNulls(1) call.
using TYsonStringBufs = std::vector<TYsonStringBuf>;
using TUnversionedValues = std::vector<TUnversionedValue>;
using TYTColumn = IUnversionedColumnarRowBatch::TColumn*;

void DoConsume(TYTToCHColumnConverter& converter, TYsonStringBufs ysons)
{
    for (const auto& yson : ysons) {
        if (!yson) {
            converter.ConsumeNulls(1);
        } else {
            converter.ConsumeYson(yson);
        }
    }
}

void DoConsume(TYTToCHColumnConverter& converter, TUnversionedValues values)
{
    converter.ConsumeUnversionedValues(values);
}

void DoConsume(TYTToCHColumnConverter& converter, TYTColumn ytColumn)
{
    converter.ConsumeYtColumn(*ytColumn);
}

void ExpectFields(const DB::IColumn& column, const std::vector<DB::Field>& expectedFields)
{
    ASSERT_EQ(expectedFields.size(), column.size());

    for (int index = 0; index < std::ssize(column); ++index) {
        EXPECT_EQ(expectedFields[index], column[index]) << "Mismatch at position " << index;
        if (!(expectedFields[index] == column[index])) {
            YT_ABORT();
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

class TYTToCHConversionTest
    : public ::testing::Test
{
public:
    void SetUp() override
    {
        Settings_ = New<TConversionSettings>();
    }

protected:
    TConversionSettingsPtr Settings_;
    TRowBufferPtr RowBuffer_ = New<TRowBuffer>();

    template <class TExpectedColumnType = void>
    void ExpectDataConversion(TComplexTypeFieldDescriptor descriptor, const auto& input, const std::vector<DB::Field>& expectedFields) const
    {
        TYTToCHColumnConverter converter(descriptor, Settings_);
        converter.InitColumn();
        DoConsume(converter, input);
        auto column = converter.FlushColumn();

        if constexpr (!std::is_void_v<TExpectedColumnType>) {
            EXPECT_NE(dynamic_cast<const TExpectedColumnType*>(column.get()), nullptr);
        }

        ExpectFields(*column, expectedFields);
    }

    void ExpectThrowOnDataConversion(const TComplexTypeFieldDescriptor& descriptor, const auto& input) const
    {
        TYTToCHColumnConverter converter(descriptor, Settings_);
        converter.InitColumn();
        EXPECT_THROW(DoConsume(converter, input), std::exception);
    }

    void ExpectDataConversion(
        TComplexTypeFieldDescriptor descriptor,
        const TYTColumn& ytColumn,
        TRange<DB::UInt8> filterHint,
        const std::vector<DB::Field>& expectedFields) const
    {
        TYTToCHColumnConverter converter(descriptor, Settings_);
        converter.InitColumn();
        converter.ConsumeYtColumn(*ytColumn, filterHint);
        auto chColumn = converter.FlushColumn();

        ExpectFields(*chColumn, expectedFields);
    }

    void ExpectTypeConversion(TComplexTypeFieldDescriptor descriptor, const DB::DataTypePtr& expectedDataType) const
    {
        TYTToCHColumnConverter converter(descriptor, Settings_);
        ValidateTypeEquality(converter.GetDataType(), expectedDataType);
    }
};

////////////////////////////////////////////////////////////////////////////////

TYsonStringBufs ToYsonStringBufs(std::vector<TString>& ysonStrings)
{
    TYsonStringBufs result;
    result.reserve(ysonStrings.size());
    for (const auto& ysonString : ysonStrings) {
        if (ysonString.empty()) {
            result.emplace_back();
        } else {
            result.emplace_back(ysonString);
        }
    }
    return result;
}

std::pair<TUnversionedValues, std::any> YsonStringBufsToVariadicUnversionedValues(TYsonStringBufs ysons)
{
    auto rowBuffer = New<TRowBuffer>();
    TUnversionedValues result;
    for (const auto& yson : ysons) {
        if (yson) {
            result.push_back(TryDecodeUnversionedAnyValue(MakeUnversionedAnyValue(yson.AsStringBuf()), rowBuffer));
        } else {
            result.push_back(MakeUnversionedNullValue());
        }
        result.back() = rowBuffer->CaptureValue(result.back());
    }
    return {result, rowBuffer};
}

std::pair<TUnversionedValues, std::any> YsonStringBufsToAnyUnversionedValues(TYsonStringBufs ysons)
{
    auto rowBuffer = New<TRowBuffer>();
    TUnversionedValues result;
    for (const auto& yson : ysons) {
        if (yson) {
            result.emplace_back(rowBuffer->CaptureValue(MakeUnversionedAnyValue(yson.AsStringBuf())));
        } else {
            result.emplace_back(MakeUnversionedNullValue());
        }
    }
    return {result, rowBuffer};
}

std::pair<TYTColumn, std::any> UnversionedValuesToYtColumn(TUnversionedValues values, TColumnSchema columnSchema)
{
    TDataBlockWriter blockWriter;
    auto writer = CreateUnversionedColumnWriter(
        /*columnIndex*/ 0,
        columnSchema,
        &blockWriter,
        GetNullMemoryUsageTracker(),
        /*serializeFloatsAsDoubles*/ false,
        /*maxValueCount*/ 128 * 1024);

    for (const auto& value : values) {
        TUnversionedRowBuilder builder;
        builder.AddValue(value);
        TUnversionedRow row = builder.GetRow();
        writer->WriteUnversionedValues(TRange(&row, 1));
    }

    writer->FinishBlock(/*blockIndex*/ 0);
    auto block = blockWriter.DumpBlock(/*blockIndex*/ 0, values.size());
    auto meta = writer->ColumnMeta();

    auto reader = CreateUnversionedColumnReader(columnSchema, meta, /*columnIndex*/ 0, /*columnId*/ 0, /*sortOrder*/ std::nullopt);

    struct TTag
    { };

    reader->SetCurrentBlock(MergeRefsToRef<TTag>(block.Data), /*blockIndex*/ 0);

    auto columns = std::make_unique<IUnversionedColumnarRowBatch::TColumn[]>(reader->GetBatchColumnCount());
    reader->ReadColumnarBatch(TMutableRange(columns.get(), reader->GetBatchColumnCount()), values.size());

    struct TOwner
    {
        decltype(columns) Columns;
        decltype(reader) Reader;
        decltype(block) Block;
    };

    auto ytColumn = &columns[0];
    ytColumn->Type = columnSchema.LogicalType();

    auto owner = std::make_shared<TOwner>();
    owner->Columns = std::move(columns);
    owner->Block = std::move(block);
    owner->Reader = std::move(reader);

    return {ytColumn, owner};
}

////////////////////////////////////////////////////////////////////////////////

bool IsDecimalRepresentable(const TString& decimal, int precision, int scale)
{
    auto decimalPoint = std::find(decimal.begin(), decimal.end(), '.');
    auto isDigit = [] (unsigned char c) { return std::isdigit(c); };

    auto digitsBeforePoint = std::count_if(decimal.begin(), decimalPoint, isDigit);
    auto digitsAfterPoint = std::count_if(decimalPoint, decimal.end(), isDigit);

    if (digitsAfterPoint > scale) {
        return false;
    }
    if (scale + digitsBeforePoint > precision) {
        return false;
    }

    return true;
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TYTToCHConversionTest, AnyPassthrough)
{
    std::vector<TString> ysons = {
        "42",
        "xyz",
        "[42; xyz]",
        "{foo={bar={baz=42}}}",
    };

    for (auto& yson : ysons) {
        yson = ToString(ConvertToYsonString(TYsonString(yson), EYsonFormat::Binary));
    }

    auto logicalType = SimpleLogicalType(ESimpleLogicalValueType::Any);
    TComplexTypeFieldDescriptor descriptor(logicalType);

    auto anyYsons = ToYsonStringBufs(ysons);
    auto [anyUnversionedValues, anyUnversionedValuesOwner] = YsonStringBufsToAnyUnversionedValues(anyYsons);
    auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(anyUnversionedValues, TColumnSchema(/*name*/ "", logicalType));


    for (const auto& ysonFormat : TEnumTraits<EExtendedYsonFormat>::GetDomainValues()) {
        Settings_->Composite->DefaultYsonFormat = ysonFormat;

        ExpectTypeConversion(descriptor, std::make_shared<DB::DataTypeString>());

        std::vector<DB::Field> expectedFields;
        for (const auto& yson : ysons) {
            expectedFields.emplace_back(std::string(ConvertToYsonStringExtendedFormat(TYsonString(yson), ysonFormat).AsStringBuf()));
        }

        ExpectDataConversion(descriptor, anyYsons, expectedFields);
        ExpectDataConversion(descriptor, anyUnversionedValues, expectedFields);
        ExpectDataConversion(descriptor, ytColumn, expectedFields);
    }
}

TEST_F(TYTToCHConversionTest, SimpleTypes)
{
    // Prepare test values as YSON.
    std::vector<TString> ysonStringsInt8 = {
        "42",
        "-1",
        "-128",
        "127",
    };
    std::vector<TString> ysonStringsInt16 = {
        ToString(std::numeric_limits<i16>::min()),
        ToString(std::numeric_limits<i16>::max()),
    };
    AppendVector(ysonStringsInt16, ysonStringsInt8);
    std::vector<TString> ysonStringsInt32 = {
        ToString(std::numeric_limits<i32>::min()),
        ToString(std::numeric_limits<i32>::max()),
    };
    AppendVector(ysonStringsInt32, ysonStringsInt16);
    std::vector<TString> ysonStringsInt64 = {
        ToString(std::numeric_limits<i64>::min()),
        ToString(std::numeric_limits<i64>::max()),
    };
    AppendVector(ysonStringsInt64, ysonStringsInt32);

    std::vector<TString> ysonStringsUint8 = {
        "42u",
        "255u",
        "0u",
    };
    std::vector<TString> ysonStringsUint16 = {
        ToString(std::numeric_limits<ui16>::max()) + "u",
    };
    AppendVector(ysonStringsUint16, ysonStringsUint8);
    std::vector<TString> ysonStringsUint32 = {
        ToString(std::numeric_limits<ui32>::max()) + "u",
    };
    AppendVector(ysonStringsUint32, ysonStringsUint16);
    std::vector<TString> ysonStringsUint64 = {
        ToString(std::numeric_limits<ui64>::max()) + "u",
    };
    AppendVector(ysonStringsUint64, ysonStringsUint32);

    std::vector<TString> ysonStringsBool = {
        "%false",
        "%true",
    };

    std::vector<TString> ysonStringsString = {
        "\"foo\"",
        "\"\"",
    };

    std::vector<TString> ysonStringsFloat = {
        "3.14",
        "-2.718",
        "%nan ",
        "%inf ",
        "%-inf ",
        "0.0",
    };

    std::vector<TString> ysonStringsJson = {
        R"("{\"foo\":\"bar\", \"bar\":[\"baz\"]}")",
        R"("{\"id\":1}")",
        R"("{}")",
    };

    auto ysonsInt8 = ToYsonStringBufs(ysonStringsInt8);
    auto ysonsInt16 = ToYsonStringBufs(ysonStringsInt16);
    auto ysonsInt32 = ToYsonStringBufs(ysonStringsInt32);
    auto ysonsInt64 = ToYsonStringBufs(ysonStringsInt64);
    auto ysonsUint8 = ToYsonStringBufs(ysonStringsUint8);
    auto ysonsUint16 = ToYsonStringBufs(ysonStringsUint16);
    auto ysonsUint32 = ToYsonStringBufs(ysonStringsUint32);
    auto ysonsUint64 = ToYsonStringBufs(ysonStringsUint64);
    auto ysonsBool = ToYsonStringBufs(ysonStringsBool);
    auto ysonsString = ToYsonStringBufs(ysonStringsString);
    auto ysonsFloat = ToYsonStringBufs(ysonStringsFloat);
    auto ysonsJson = ToYsonStringBufs(ysonStringsJson);

    // Dummy variables are replacing template class parameters which are currently not available for lambdas.
    auto testAsType = [&] (
        const TYsonStringBufs ysons,
        ESimpleLogicalValueType simpleLogicalValueType,
        DB::DataTypePtr expectedDataType,
        auto ytTypeDummy,
        auto chTypeDummy,
        bool isLowCardinality)
    {
        YT_TLOG_TRACE("Running tests")
            .With("Type", simpleLogicalValueType);

        using TYtType = decltype(ytTypeDummy);
        using TChType = decltype(chTypeDummy);

        std::vector<DB::Field> expectedFields;
        for (const auto& yson : ysons) {
            expectedFields.emplace_back(TChType(ConvertTo<TYtType>(yson)));
        }

        auto logicalType = SimpleLogicalType(simpleLogicalValueType);

        if (isLowCardinality) {
            logicalType = TaggedLogicalType(LowCardinalityTag, std::move(logicalType));
            expectedDataType = std::make_shared<DB::DataTypeLowCardinality>(expectedDataType);
        }

        auto [unversionedValues, unversionedValuesOwner] = YsonStringBufsToVariadicUnversionedValues(ysons);
        TColumnSchema columnSchemaRequired(/*name*/ "", logicalType);
        TColumnSchema columnSchemaOptional(/*name*/ "", OptionalLogicalType(logicalType));
        auto [ytColumnOptional, ytColumnOptionalOwner] = UnversionedValuesToYtColumn(unversionedValues, columnSchemaOptional);
        auto [ytColumnRequired, ytColumnRequiredOwner] = UnversionedValuesToYtColumn(unversionedValues, columnSchemaRequired);

        TComplexTypeFieldDescriptor descriptor(logicalType);
        ExpectTypeConversion(descriptor, expectedDataType);
        ExpectDataConversion(descriptor, ysons, expectedFields);
        ExpectDataConversion(descriptor, unversionedValues, expectedFields);
        ExpectDataConversion(descriptor, ytColumnOptional, expectedFields);
        ExpectDataConversion(descriptor, ytColumnRequired, expectedFields);
    };

    testAsType(ysonsFloat, ESimpleLogicalValueType::Float, std::make_shared<DB::DataTypeNumber<float>>(), double(), float(), false);
    testAsType(ysonsFloat, ESimpleLogicalValueType::Double, std::make_shared<DB::DataTypeNumber<double>>(), double(), double(), false);
    testAsType(ysonsBool, ESimpleLogicalValueType::Boolean, GetDataTypeBoolean(), bool(), DB::UInt8(), false);
    for (bool isLowCardinality : {false, true}) {
        testAsType(ysonsInt8, ESimpleLogicalValueType::Int8, std::make_shared<DB::DataTypeNumber<DB::Int8>>(), i8(), i8(), isLowCardinality);
        testAsType(ysonsInt16, ESimpleLogicalValueType::Int16, std::make_shared<DB::DataTypeNumber<i16>>(), i16(), i16(), isLowCardinality);
        testAsType(ysonsInt32, ESimpleLogicalValueType::Int32, std::make_shared<DB::DataTypeNumber<i32>>(), i32(), i32(), isLowCardinality);
        testAsType(ysonsInt64, ESimpleLogicalValueType::Int64, std::make_shared<DB::DataTypeNumber<i64>>(), i64(), i64(), isLowCardinality);
        testAsType(ysonsInt64, ESimpleLogicalValueType::Interval, std::make_shared<DB::DataTypeInterval>(DB::IntervalKind::Kind::Microsecond), i64(), i64(), isLowCardinality);
        testAsType(ysonsInt64, ESimpleLogicalValueType::Interval64, std::make_shared<DB::DataTypeInterval>(DB::IntervalKind::Kind::Microsecond), i64(), i64(), isLowCardinality);
        testAsType(ysonsUint8, ESimpleLogicalValueType::Uint8, std::make_shared<DB::DataTypeNumber<DB::UInt8>>(), DB::UInt8(), DB::UInt8(), isLowCardinality);
        testAsType(ysonsUint16, ESimpleLogicalValueType::Uint16, std::make_shared<DB::DataTypeNumber<ui16>>(), ui16(), ui16(), isLowCardinality);
        testAsType(ysonsUint32, ESimpleLogicalValueType::Uint32, std::make_shared<DB::DataTypeNumber<ui32>>(), ui32(), ui32(), isLowCardinality);
        testAsType(ysonsUint64, ESimpleLogicalValueType::Uint64, std::make_shared<DB::DataTypeNumber<ui64>>(), ui64(), ui64(), isLowCardinality);
        testAsType(ysonsUint16, ESimpleLogicalValueType::Date, std::make_shared<DB::DataTypeDate>(), ui16(), ui16(), isLowCardinality);
        testAsType(ysonsInt32, ESimpleLogicalValueType::Date32, std::make_shared<DB::DataTypeDate32>(), i32(), i32(), isLowCardinality);
        testAsType(ysonsUint32, ESimpleLogicalValueType::Datetime, std::make_shared<DB::DataTypeDateTime>(), ui32(), ui32(), isLowCardinality);
        testAsType(ysonsString, ESimpleLogicalValueType::String, std::make_shared<DB::DataTypeString>(), TString(), std::string(), isLowCardinality);
        testAsType(ysonsJson, ESimpleLogicalValueType::Json, std::make_shared<DB::DataTypeString>(), TString(), std::string(), isLowCardinality);
    }
}

TEST_F(TYTToCHConversionTest, DateTime64Types)
{
    std::vector<ui64> ysonUnsignedValues = {
        0,
        42,
        1234,
        12345,
        654321,
        7777777,
    };
    std::vector<i64> ysonSignedValues = {
        -7777777,
        -654321,
        -12345,
        -1234,
        -42,
        -1,
        0,
        42,
        1234,
        12345,
        654321,
        7777777,
    };

    std::vector<TString> ysonUnsignedStrings;
    ysonUnsignedStrings.reserve(ysonUnsignedValues.size());
    for (const auto& val : ysonUnsignedValues) {
        ysonUnsignedStrings.emplace_back(ConvertToYsonString(val).ToString());
    }

    std::vector<TString> ysonSignedStrings;
    ysonSignedStrings.reserve(ysonSignedValues.size());
    for (const auto& val : ysonSignedValues) {
        ysonSignedStrings.emplace_back(ToString(val));
    }

    auto ysonsUnsigned = ToYsonStringBufs(ysonUnsignedStrings);
    auto ysonsSigned = ToYsonStringBufs(ysonSignedStrings);


    auto testAsType = [&] (
        ESimpleLogicalValueType simpleLogicalValueType,
        int scale,
        auto ysonValues,
        TYsonStringBufs ysons)
    {
        DB::DataTypePtr expectedDataType = std::make_shared<DB::DataTypeDateTime64>(scale);
        std::vector<DB::Field> expectedFields;
        for (const auto& ytValue : ysonValues) {
            expectedFields.emplace_back(DB::DecimalField(DB::DateTime64(ytValue), scale));
        }

        auto logicalType = SimpleLogicalType(simpleLogicalValueType);

        auto [unversionedValues, _] = YsonStringBufsToVariadicUnversionedValues(ysons);
        TColumnSchema columnSchemaRequired(/*name*/ "", logicalType);
        TColumnSchema columnSchemaOptional(/*name*/ "", OptionalLogicalType(logicalType));
        auto [ytColumnOptional, ytColumnOptionalOwner] = UnversionedValuesToYtColumn(unversionedValues, columnSchemaOptional);
        auto [ytColumnRequired, ytColumnRequiredOwner] = UnversionedValuesToYtColumn(unversionedValues, columnSchemaRequired);

        TComplexTypeFieldDescriptor descriptor(logicalType);
        ExpectTypeConversion(descriptor, expectedDataType);
        ExpectDataConversion(descriptor, ysons, expectedFields);
        ExpectDataConversion(descriptor, unversionedValues, expectedFields);
        ExpectDataConversion(descriptor, ytColumnOptional, expectedFields);
        ExpectDataConversion(descriptor, ytColumnRequired, expectedFields);
    };

    testAsType(ESimpleLogicalValueType::Datetime64, 0, ysonSignedValues, ysonsSigned);
    testAsType(ESimpleLogicalValueType::Timestamp, 6, ysonUnsignedValues, ysonsUnsigned);
    testAsType(ESimpleLogicalValueType::Timestamp64, 6, ysonSignedValues, ysonsSigned);

    {
        auto columnSchema = TColumnSchema(
            /*name*/ "",
            SimpleLogicalType(ESimpleLogicalValueType::Timestamp));
        TComplexTypeFieldDescriptor descriptor(columnSchema);
        auto converter = TYTToCHColumnConverter(descriptor, Settings_, /*isReadConversions*/ false);
        auto dataType = converter.GetDataType();
        ASSERT_EQ("DateTime64(6)", dataType->getName());
    }
}

TEST_F(TYTToCHConversionTest, TzTypes)
{
    std::vector<i64> timestamps = {-7777777, 0, 42, 1234567};
    std::vector<std::string> tzNames = {"Europe/Moscow", "UTC", "America/New_York", "Asia/Tokyo"};

    std::vector<TString> ysonStrings;
    std::vector<DB::Field> expectedPlainFields;
    std::vector<DB::Field> expectedTupleFields;
    for (const auto& [index, timestamp] : Enumerate(timestamps)) {
        auto tzString = NTzTypes::MakeTzString<i64>(timestamp, tzNames[index]);
        ysonStrings.emplace_back(ConvertToYsonString(tzString).ToString());
        auto value = DB::DecimalField(DB::DateTime64(timestamp), /*scale*/ 6);
        expectedPlainFields.emplace_back(value);
        expectedTupleFields.emplace_back(DB::Tuple{
            DB::Field(value),
            DB::Field(static_cast<DB::UInt64>(NTzTypes::GetTzIndex(tzNames[index]))),
        });
    }

    auto ysons = ToYsonStringBufs(ysonStrings);
    auto [values, valuesOwner] = YsonStringBufsToVariadicUnversionedValues(ysons);

    auto testConversion = [&] (
        const TLogicalTypePtr& logicalType,
        const DB::DataTypePtr& expectedDataType,
        const std::vector<DB::Field>& expectedFields)
    {
        auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(values, TColumnSchema(/*name*/ "", logicalType));
        TComplexTypeFieldDescriptor descriptor(logicalType);
        ExpectTypeConversion(descriptor, expectedDataType);
        ExpectDataConversion(descriptor, ysons, expectedFields);
        ExpectDataConversion(descriptor, values, expectedFields);
        ExpectDataConversion(descriptor, ytColumn, expectedFields);
        ExpectDataConversion(descriptor, TYsonStringBufs{TYsonStringBuf{}}, {expectedDataType->getDefault()});
    };

    auto tzType = SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp64);
    auto valueDataType = std::make_shared<DB::DataTypeDateTime64>(6);
    testConversion(tzType, valueDataType, expectedPlainFields);

    // Under TzAsTupleTag, tz types are represented as `Tuple(value, tz)`, including nested ones.
    auto tupleDataType = std::make_shared<DB::DataTypeTuple>(
        DB::DataTypes{valueDataType, std::make_shared<DB::DataTypeUInt16>()},
        DB::Names{"value", "tz"});
    testConversion(TaggedLogicalType(TzAsTupleTag, tzType), tupleDataType, expectedTupleFields);
    {
        TComplexTypeFieldDescriptor descriptor(TaggedLogicalType(TzAsTupleTag, ListLogicalType(tzType)));
        ExpectTypeConversion(descriptor, std::make_shared<DB::DataTypeArray>(tupleDataType));
    }
    {
        // Other tags do not change the representation.
        TComplexTypeFieldDescriptor descriptor(TaggedLogicalType("tag", tzType));
        ExpectTypeConversion(descriptor, valueDataType);
    }
}

TEST_F(TYTToCHConversionTest, OptionalTzTypesAsTuples)
{
    Settings_->Composite->EnableComplexNullConverison = false;

    auto timezone = NTzTypes::GetTzIndex("Europe/Moscow");
    auto tzString = NTzTypes::MakeTzString<i64>(42, timezone);
    std::vector<TString> ysonStrings = {ConvertToYsonString(tzString).ToString(), "#", ""};
    auto ysons = ToYsonStringBufs(ysonStrings);
    auto [values, valuesOwner] = YsonStringBufsToVariadicUnversionedValues(ysons);

    auto optionalTzType = OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp64));
    auto logicalType = TaggedLogicalType(TzAsTupleTag, optionalTzType);
    TComplexTypeFieldDescriptor descriptor(logicalType);
    auto tupleType = std::make_shared<DB::DataTypeTuple>(
        DB::DataTypes{
            DB::makeNullable(std::make_shared<DB::DataTypeDateTime64>(6)),
            DB::makeNullable(std::make_shared<DB::DataTypeUInt16>()),
        },
        DB::Names{"value", "tz"});

    DB::Field valueTuple = DB::Tuple{
        DB::Field(DB::DecimalField(DB::DateTime64(42), /*scale*/ 6)),
        DB::Field(static_cast<DB::UInt64>(timezone)),
    };
    DB::Field nullTuple = DB::Tuple{DB::Field(), DB::Field()};
    std::vector<DB::Field> expectedFields = {valueTuple, nullTuple, nullTuple};

    auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(values, TColumnSchema(/*name*/ "", optionalTzType));
    ExpectTypeConversion(descriptor, tupleType);
    ExpectDataConversion(descriptor, ysons, expectedFields);
    ExpectDataConversion(descriptor, values, expectedFields);
    ExpectDataConversion(descriptor, ytColumn, expectedFields);

    TComplexTypeFieldDescriptor listDescriptor(TaggedLogicalType(TzAsTupleTag, ListLogicalType(optionalTzType)));
    std::vector<TString> listYsonStrings = {Format("[%v;#]", ysonStrings.front())};
    ExpectTypeConversion(listDescriptor, std::make_shared<DB::DataTypeArray>(tupleType));
    ExpectDataConversion(listDescriptor, ToYsonStringBufs(listYsonStrings), {DB::Array{valueTuple, nullTuple}});
}

TEST_F(TYTToCHConversionTest, TzRoundTripMatrix)
{
    const auto defaultTimezone = DateLUT::instance().getTimeZone();
    const auto moscow = NTzTypes::GetTzIndex("Europe/Moscow");
    const auto tokyo = NTzTypes::GetTzIndex("Asia/Tokyo");

    auto checkType = [&] <class T> (ESimpleLogicalValueType ytType, DB::DataTypePtr chType, T min, T max) {
        SCOPED_TRACE(Format("%lv", ytType));
        auto tzType = SimpleLogicalType(ytType);
        auto optionalTzType = OptionalLogicalType(tzType);
        auto stringType = SimpleLogicalType(ESimpleLogicalValueType::String);
        auto tzYson = [] (T value, auto timezone) {
            return ConvertToYsonString(NTzTypes::MakeTzString(value, timezone)).ToString();
        };
        const auto first = tzYson(min, static_cast<ui16>(moscow));
        const auto second = tzYson(max, static_cast<ui16>(tokyo));
        const auto sameInstant = tzYson(min, static_cast<ui16>(tokyo));

        for (bool asTuple : {false, true}) {
            SCOPED_TRACE(asTuple ? "tuple" : "plain");
            auto valueDataType = chType;
            auto optionalDataType = DB::makeNullable(chType);
            if (asTuple) {
                auto zoneType = std::make_shared<DB::DataTypeUInt16>();
                valueDataType = std::make_shared<DB::DataTypeTuple>(
                    DB::DataTypes{chType, zoneType},
                    DB::Names{"value", "tz"});
                optionalDataType = std::make_shared<DB::DataTypeTuple>(
                    DB::DataTypes{optionalDataType, DB::makeNullable(zoneType)},
                    DB::Names{"value", "tz"});
            }

            const auto firstOutput = asTuple ? first : tzYson(min, defaultTimezone);
            const auto secondOutput = asTuple ? second : tzYson(max, defaultTimezone);
            auto check = [&] (
                const TLogicalTypePtr& ytType,
                const DB::DataTypePtr& expectedCHType,
                std::vector<TString> input,
                const std::vector<TString>& expected)
            {
                SCOPED_TRACE(Format("%v", *ytType));
                TComplexTypeFieldDescriptor descriptor(asTuple ? TaggedLogicalType(TzAsTupleTag, ytType) : ytType);
                auto ysons = ToYsonStringBufs(input);
                auto [rows, rowsOwner] = YsonStringBufsToVariadicUnversionedValues(ysons);
                auto [column, columnOwner] = UnversionedValuesToYtColumn(rows, TColumnSchema("tz", ytType));

                auto checkInput = [&] (const auto& source, const char* sourceName) {
                    SCOPED_TRACE(sourceName);
                    TYTToCHColumnConverter reader(descriptor, Settings_);
                    ValidateTypeEquality(reader.GetDataType(), expectedCHType);
                    reader.InitColumn();
                    DoConsume(reader, source);

                    TCHToYTConverter writer(reader.GetDataType(), Settings_, descriptor.GetType());
                    EXPECT_EQ(*writer.GetLogicalType(), *ytType);
                    auto output = writer.ConvertColumnToUnversionedValues(reader.FlushColumn());
                    ASSERT_EQ(output.size(), expected.size());
                    for (int index = 0; index < std::ssize(output); ++index) {
                        SCOPED_TRACE(index);
                        if (expected[index] == "#") {
                            EXPECT_EQ(output[index].Type, EValueType::Null);
                        } else if (IsV3Composite(ytType)) {
                            ASSERT_EQ(output[index].Type, EValueType::Composite);
                            ValidateComplexLogicalType(output[index].AsStringBuf(), ytType);
                            EXPECT_TRUE(AreNodesEqual(
                                ConvertToNode(TYsonStringBuf(output[index].AsStringBuf())),
                                ConvertToNode(TYsonStringBuf(expected[index]))));
                        } else {
                            ASSERT_EQ(output[index].Type, EValueType::String);
                            EXPECT_EQ(output[index].AsStringBuf(), ConvertTo<std::string>(TYsonStringBuf(expected[index])));
                        }
                    }
                };
                checkInput(ysons, "YSON");
                checkInput(rows, "unversioned rows");
                checkInput(column, "columnar");
            };

            check(tzType, valueDataType,
                {first,       second,       sameInstant,                         first},
                {firstOutput, secondOutput, asTuple ? sameInstant : firstOutput, firstOutput});
            check(optionalTzType, optionalDataType,
                {first,       "#", second,       "#"},
                {firstOutput, "#", secondOutput, "#"});
            check(optionalTzType, optionalDataType, {"#", "#"}, {"#", "#"});
            check(ListLogicalType(tzType), std::make_shared<DB::DataTypeArray>(valueDataType),
                {Format("[%v;%v]", first,       sameInstant),                         "[]"},
                {Format("[%v;%v]", firstOutput, asTuple ? sameInstant : firstOutput), "[]"});
            check(ListLogicalType(optionalTzType), std::make_shared<DB::DataTypeArray>(optionalDataType),
                {Format("[%v;#;%v]", first,       second),       "[]"},
                {Format("[%v;#;%v]", firstOutput, secondOutput), "[]"});
            check(ListLogicalType(ListLogicalType(tzType)),
                std::make_shared<DB::DataTypeArray>(std::make_shared<DB::DataTypeArray>(valueDataType)),
                {Format("[[];[%v;%v]]", first,       second)},
                {Format("[[];[%v;%v]]", firstOutput, secondOutput)});

            const std::vector<TString> pairInput  = {Format("[%v;#]", first),       Format("[%v;%v]", second,       first)};
            const std::vector<TString> pairOutput = {Format("[%v;#]", firstOutput), Format("[%v;%v]", secondOutput, firstOutput)};
            const DB::DataTypes pairDataTypes{valueDataType, optionalDataType};
            check(TupleLogicalType({tzType, optionalTzType}), std::make_shared<DB::DataTypeTuple>(pairDataTypes),
                pairInput, pairOutput);
            check(StructLogicalType({
                    {.Name = "required", .StableName = "required", .Type = tzType},
                    {.Name = "optional", .StableName = "optional", .Type = optionalTzType},
                }, {}),
                std::make_shared<DB::DataTypeTuple>(pairDataTypes, DB::Names{"required", "optional"}),
                pairInput, pairOutput);
            check(DictLogicalType(stringType, optionalTzType),
                std::make_shared<DB::DataTypeMap>(std::make_shared<DB::DataTypeString>(), optionalDataType),
                {Format("[[\"first\";%v];[\"second\";#]]", first),       "[]"},
                {Format("[[\"first\";%v];[\"second\";#]]", firstOutput), "[]"});
            check(DictLogicalType(tzType, stringType),
                std::make_shared<DB::DataTypeMap>(valueDataType, std::make_shared<DB::DataTypeString>()),
                {Format("[[%v;\"first\"];[%v;\"second\"]]", first,       second)},
                {Format("[[%v;\"first\"];[%v;\"second\"]]", firstOutput, secondOutput)});
        }
    };

    checkType(ESimpleLogicalValueType::TzDate, std::make_shared<DB::DataTypeDate>(),
        ui16(0), static_cast<ui16>(DateUpperBound - 1));
    checkType(ESimpleLogicalValueType::TzDatetime, std::make_shared<DB::DataTypeDateTime>(),
        ui32(0), static_cast<ui32>(DatetimeUpperBound - 1));
    checkType(ESimpleLogicalValueType::TzTimestamp, std::make_shared<DB::DataTypeDateTime64>(6),
        ui64(0), TimestampUpperBound - 1);
    checkType(ESimpleLogicalValueType::TzDate32, std::make_shared<DB::DataTypeDate32>(),
        static_cast<i32>(Date32LowerBound), static_cast<i32>(Date32UpperBound - 1));
    checkType(ESimpleLogicalValueType::TzDatetime64, std::make_shared<DB::DataTypeDateTime64>(0),
        Datetime64LowerBound, Datetime64UpperBound - 1);
    checkType(ESimpleLogicalValueType::TzTimestamp64, std::make_shared<DB::DataTypeDateTime64>(6),
        Timestamp64LowerBound, Timestamp64UpperBound - 1);
}

// Builds four YTsaurus column layouts for the same six logical rows, reads a five-row slice, and checks what
// ClickHouse gets. It exercises every combination of run-length encoding (RLE) and dictionary encoding, in both plain
// and tuple output modes, with and without a filter hint. The subtle case is that the slice starts halfway through
// a run and the hint asks to skip one row of that run while keeping the next.
TEST_F(TYTToCHConversionTest, TzColumnarEncodings)
{
    using TBatch = IUnversionedColumnarRowBatch;
    auto type = OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::TzDate32));
    const ui16 moscow = NTzTypes::GetTzIndex("Europe/Moscow");
    const ui16 tokyo = NTzTypes::GetTzIndex("Asia/Tokyo");
    const std::string first = NTzTypes::MakeTzString<i32>(-42, moscow);
    const std::string second = NTzTypes::MakeTzString<i32>(73, tokyo);
    constexpr int AvgLength = NTzTypes::GetTzStringSize<i32>();
    const ui64 runStarts[] = {0, 3, 5};
    const DB::UInt8 filterHint[] = {0, 1, 1, 0, 1};

    for (bool rle : {false, true}) {
        for (bool dictionary : {false, true}) {
            SCOPED_TRACE(::testing::Message() << "RLE: " << rle << ", dictionary: " << dictionary);
            // Encoded as:
            // 0 -- NULL
            // 1 -- A (first)
            // 2 -- B (second)
            // Input data is: [A, A, A, NULL, NULL, B]
            // When RLE is off, data is represented as indexes {1, 1, 1, 0, 0, 2},
            // when RLE is on, data is represented as distinct _runs_: {1 (with length 3), 0 (length 2), 2 (length 1)}
            const auto indexes = rle ? std::vector<ui32>{1, 0, 2} : std::vector<ui32>{1, 1, 1, 0, 0, 2};
            // | RLE | Dictionary | `indexes`            | Entries in the byte-storing leaf |
            // |-----|------------|----------------------|----------------------------------|
            // | Off | Off        | `[1, 1, 1, 0, 0, 2]` | `[A, A, A, NULL, NULL, B]`       |
            // | Off | On         | `[1, 1, 1, 0, 0, 2]` | `[A, B]`                         |
            // | On  | Off        | `[1, 0, 2]`          | `[A, NULL, B]`                   |
            // | On  | On         | `[1, 0, 2]`          | `[A, B]`                         |
            const auto storedValues = dictionary ? std::vector<ui32>{1, 2} : indexes;
            std::string strings;
            std::vector<ui32> offsets;
            ui8 bitmap = 0;
            for (auto index : storedValues) {
                if (index == 0) {
                    bitmap |= 1U << offsets.size();
                } else {
                    strings += index == 1 ? first : second;
                }
                offsets.push_back(ZigZagEncode32(static_cast<i32>(
                    std::ssize(strings) - AvgLength * (std::ssize(offsets) + 1))));
            }

            TBatch::TColumn values{
                .StartIndex = 0,
                .ValueCount = std::ssize(offsets),
                .Type = type,
                .Values = TBatch::TValueBuffer{
                    .BitWidth = 32,
                    .ZigZagEncoded = true,
                    .Data = TRef(offsets.data(), offsets.size() * sizeof(ui32)),
                },
                .Strings = TBatch::TStringBuffer{
                    .AvgLength = AvgLength,
                    .Data = TRef::FromString(strings),
                },
            };
            if (!dictionary) {
                values.NullBitmap = TBatch::TBitmap{TRef::FromPod(bitmap)};
            }

            TBatch::TColumn dictionaryColumn{
                .StartIndex = 0,
                .ValueCount = std::ssize(indexes),
                .Type = type,
                .Dictionary = TBatch::TDictionaryEncoding{
                    .DictionaryId = TBatch::GenerateDictionaryId(),
                    .ZeroMeansNull = true,
                    .ValueColumn = &values,
                },
                .Values = TBatch::TValueBuffer{
                    .BitWidth = 32,
                    .Data = TRef(indexes.data(), indexes.size() * sizeof(ui32)),
                },
            };
            auto& encoded = dictionary ? dictionaryColumn : values;
            TBatch::TColumn rleColumn{
                .StartIndex = 0,
                .ValueCount = 6,
                .Type = type,
                .Rle = TBatch::TRleEncoding{&encoded},
                .Values = TBatch::TValueBuffer{
                    .BitWidth = 64,
                    .Data = TRef::FromPod(runStarts),
                },
            };
            auto& column = rle ? rleColumn : encoded;
            column.StartIndex = 1;
            column.ValueCount = std::ssize(filterHint);

            for (bool asTuple : {false, true}) {
                SCOPED_TRACE(asTuple ? "tuple" : "plain");
                TComplexTypeFieldDescriptor descriptor(asTuple ? TaggedLogicalType(TzAsTupleTag, type) : type);
                DB::Field firstValue = DB::Int64(-42);
                DB::Field secondValue = DB::Int64(73);
                DB::Field nullValue;
                DB::Field filteredValue = DB::Int64(0);
                if (asTuple) {
                    firstValue = DB::Tuple{firstValue, DB::UInt64(moscow)};
                    secondValue = DB::Tuple{secondValue, DB::UInt64(tokyo)};
                    nullValue = DB::Tuple{DB::Field(), DB::Field()};
                    filteredValue = DB::Tuple{filteredValue, DB::UInt64(0)};
                }
                ExpectDataConversion(descriptor, &column, {firstValue, firstValue, nullValue, nullValue, secondValue});
                ExpectDataConversion(
                    descriptor,
                    &column,
                    filterHint,
                    {rle ? firstValue : filteredValue, firstValue, nullValue, nullValue, secondValue});
            }
        }
    }
}

TEST_F(TYTToCHConversionTest, TzRejectsWrongPayloadLength)
{
    auto type = SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp64);
    std::vector<TString> encoded = {
        ConvertToYsonString(std::string()).ToString(),
        ConvertToYsonString(NTzTypes::MakeTzString<ui32>(42, "Europe/Moscow")).ToString(),
        ConvertToYsonString(std::string(NTzTypes::GetTzStringSize<i64>() + 1, '\0')).ToString(),
    };
    for (bool asTuple : {false, true}) {
        TComplexTypeFieldDescriptor descriptor(asTuple ? TaggedLogicalType(TzAsTupleTag, type) : type);
        for (const auto& payload : encoded) {
            auto yson = TYsonStringBufs{TYsonStringBuf(payload)};
            auto [rows, rowsOwner] = YsonStringBufsToVariadicUnversionedValues(yson);
            auto [column, columnOwner] = UnversionedValuesToYtColumn(rows, TColumnSchema("tz", type));
            ExpectThrowOnDataConversion(descriptor, yson);
            ExpectThrowOnDataConversion(descriptor, rows);
            ExpectThrowOnDataConversion(descriptor, column);
        }
    }
}

TEST_F(TYTToCHConversionTest, OptionalTzTupleReadsAllNullColumnWithoutValues)
{
    using TBatch = IUnversionedColumnarRowBatch;
    auto logicalType = OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp64));
    TComplexTypeFieldDescriptor descriptor(TaggedLogicalType(TzAsTupleTag, logicalType));

    // An all-null batch can omit both the value buffer and the null bitmap.
    TBatch::TColumn column{
        .StartIndex = 0,
        .ValueCount = 2,
        .Type = SimpleLogicalType(ESimpleLogicalValueType::Null),
    };
    const DB::Field nullTuple = DB::Tuple{DB::Field(), DB::Field()};
    ExpectDataConversion(descriptor, &column, {nullTuple, nullTuple});
}

TEST_F(TYTToCHConversionTest, NestedOptionalTzTupleReadsYson)
{
    auto logicalType = OptionalLogicalType(OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp64)));
    TComplexTypeFieldDescriptor descriptor(TaggedLogicalType(TzAsTupleTag, logicalType));
    const auto timezone = static_cast<ui16>(NTzTypes::GetTzIndex("Europe/Moscow"));
    const auto tzString = NTzTypes::MakeTzString<i64>(42, timezone);
    auto valueYson = ConvertToYsonString(tzString);

    // A missing outer optional and a present outer optional with a missing inner value
    // both appear as a tuple of nulls in ClickHouse. A present value is wrapped in a list.
    std::vector<TString> payloads = {"#", "[#]", Format("[%v]", valueYson.AsStringBuf())};
    for (const auto& payload : payloads) {
        ValidateComplexLogicalType(payload, logicalType);
    }

    const DB::Field nullTuple = DB::Tuple{DB::Field(), DB::Field()};
    const DB::Field valueTuple = DB::Tuple{DB::DecimalField(DB::DateTime64(42), 6), DB::UInt16(timezone)};
    const std::vector<DB::Field> expectedFields{nullTuple, nullTuple, valueTuple};
    auto ysons = ToYsonStringBufs(payloads);
    ExpectDataConversion(descriptor, ysons, expectedFields);

    auto [values, valuesOwner] = YsonStringBufsToAnyUnversionedValues(ysons);
    ExpectDataConversion(descriptor, values, expectedFields);

    auto [column, columnOwner] = UnversionedValuesToYtColumn(values, TColumnSchema("tz", logicalType));
    ExpectDataConversion(descriptor, column, expectedFields);
}

TEST_F(TYTToCHConversionTest, OptionalSimpleTypeAsUnversionedValue)
{
    auto intValue = MakeUnversionedInt64Value(42);
    auto nullValue = MakeUnversionedNullValue();

    auto logicalType = OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64));
    TComplexTypeFieldDescriptor descriptor(logicalType);
    TYTToCHColumnConverter converter(descriptor, Settings_);
    converter.InitColumn();

    std::vector<TUnversionedValue> values = {intValue, nullValue};

    converter.ConsumeUnversionedValues(values);

    auto column = converter.FlushColumn();
    ExpectFields(*column, std::vector<DB::Field>{
        DB::Field(42),
        DB::Field(),
    });
}

TEST_F(TYTToCHConversionTest, OptionalSimpleType)
{
    // Nesting level is the number of optional<> wrappers around int.

    std::vector<std::vector<TString>> ysonStringsByNestingLevel = {
        {}, // unused
        {"", "#", "42"},
        {"", "#", "[#]", "[42]"},
        {"", "#", "[#]", "[[#]]", "[[42]]"},
    };

    auto logicalType = SimpleLogicalType(ESimpleLogicalValueType::Int64);
    auto expectedDataType = DB::makeNullable(std::make_shared<DB::DataTypeNumber<i64>>());

    for (int nestingLevel = 1; nestingLevel <= 3; ++nestingLevel) {
        logicalType = OptionalLogicalType(std::move(logicalType));

        YT_TLOG_TRACE("Running tests")
            .With("NestingLevel", nestingLevel);
        TComplexTypeFieldDescriptor descriptor(logicalType);
        ExpectTypeConversion(descriptor, expectedDataType);

        auto ysons = ToYsonStringBufs(ysonStringsByNestingLevel[nestingLevel]);
        // <Null>s or <Int64>s.
        auto [variadicUnversionedValues, variadicUnversionedValuesOwner] = YsonStringBufsToVariadicUnversionedValues(ysons);
        // <Any>s.
        auto [anyUnversionedValues, anyUnversionedValuesOwner] = YsonStringBufsToAnyUnversionedValues(ysons);
        std::vector<DB::Field> expectedFields;
        for (int index = 0; index <= nestingLevel; ++index) {
            expectedFields.emplace_back();
        }
        expectedFields.emplace_back(42);

        ExpectDataConversion(descriptor, ysons, expectedFields);
        ExpectDataConversion(descriptor, variadicUnversionedValues, expectedFields);

        TColumnSchema columnSchema(/*name*/ "", logicalType);

        if (nestingLevel == 1) {
            // We may interpret values as unversioned values <Null>, <Null> and 42.
            auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(variadicUnversionedValues, columnSchema);
            ExpectDataConversion(descriptor, ytColumn, expectedFields);
        } else {
            // Physical type for optional<optional<int>> (and more nested types) is any,
            // so in this case we deal with string yt columns. They should be dispatched to YSON-based consumers.
            auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(anyUnversionedValues, columnSchema);
            ExpectDataConversion(descriptor, ytColumn, expectedFields);
        }
    }
}

TEST_F(TYTToCHConversionTest, TaggedString)
{
    auto stringType = SimpleLogicalType(ESimpleLogicalValueType::String);
    const std::string value("foo\0bar", 7);
    std::vector<TUnversionedValue> values = {MakeUnversionedStringValue(value)};

    for (const auto& type : {
        TaggedLogicalType("tag", stringType),
        OptionalLogicalType(TaggedLogicalType("tag", stringType)),
        TaggedLogicalType("tag", OptionalLogicalType(stringType)),
        OptionalLogicalType(TaggedLogicalType("outer", TaggedLogicalType("inner", stringType))),
    }) {
        TComplexTypeFieldDescriptor descriptor(type);
        auto expectedType = std::make_shared<DB::DataTypeString>();
        ExpectTypeConversion(descriptor, type->IsNullable() ? DB::makeNullable(expectedType) : expectedType);
        ExpectDataConversion(descriptor, values, {DB::Field(value)});
        auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(values, TColumnSchema(/*name*/ "", type));
        ExpectDataConversion(descriptor, ytColumn, {DB::Field(value)});

        if (type->IsNullable()) {
            ExpectDataConversion(descriptor, TUnversionedValues{MakeUnversionedNullValue()}, {DB::Field()});
        }
    }

    TComplexTypeFieldDescriptor descriptor(OptionalLogicalType(
        TaggedLogicalType("tag", OptionalLogicalType(stringType))));
    std::vector<TString> ysons = {"#", "[#]", "[foo]"};
    ExpectDataConversion(descriptor, ToYsonStringBufs(ysons), {DB::Field(), DB::Field(), DB::Field("foo")});
}

TEST_F(TYTToCHConversionTest, NullAndVoid)
{
    // Nesting level is the number of optional<> wrappers around null or void.

    std::vector<std::vector<TString>> ysonStringsByNestingLevel = {
        {"", "#"},
        {"", "#", "[#]"},
        {"", "#", "[#]", "[[#]]"},
    };

    auto expectedDataType = DB::makeNullable(std::make_shared<DB::DataTypeNothing>());

    for (auto simpleLogicalValueType : {ESimpleLogicalValueType::Null, ESimpleLogicalValueType::Void}) {
        auto logicalType = SimpleLogicalType(simpleLogicalValueType);

        for (int nestingLevel = 0; nestingLevel <= 2; ++nestingLevel) {
            if (nestingLevel != 0) {
                logicalType = OptionalLogicalType(std::move(logicalType));
            }

            YT_TLOG_TRACE("Running tests")
                .With("SimpleLogicalValueType", simpleLogicalValueType)
                .With("NestingLevel", nestingLevel);

            TComplexTypeFieldDescriptor descriptor(logicalType);
            ExpectTypeConversion(descriptor, expectedDataType);

            auto ysons = ToYsonStringBufs(ysonStringsByNestingLevel[nestingLevel]);
            // <Null>s or <Any>s.
            auto [variadicUnversionedValues, variadicUnversionedValuesOwner] = YsonStringBufsToVariadicUnversionedValues(ysons);
            // <Any>s.
            auto [anyUnversionedValues, anyUnversionedValuesOwner] = YsonStringBufsToAnyUnversionedValues(ysons);
            std::vector<DB::Field> expectedFields(nestingLevel + 2);

            ExpectDataConversion(descriptor, ysons, expectedFields);
            ExpectDataConversion(descriptor, variadicUnversionedValues, expectedFields);

            TColumnSchema columnSchema(/*name*/ "", logicalType);

            if (nestingLevel == 0) {
                // We may interpret values as unversioned values <Null> and <Null>.
                auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(variadicUnversionedValues, columnSchema);
                ExpectDataConversion(descriptor, ytColumn, expectedFields);
            } else {
                // Physical type for optional<null/void> (and more nested types) is any,
                // so in this case we deal with string yt columns. They should be dispatched to YSON-based consumers.
                auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(anyUnversionedValues, columnSchema);
                ExpectDataConversion(descriptor, ytColumn, expectedFields);
            }
        }
    }
}

TEST_F(TYTToCHConversionTest, ListInt32)
{
    std::vector<TString> ysonStringsListInt32 = {
        "[42;57]",
        "[]",
        "[58;124;99;]",
        "",
        "[-1]",
    };
    auto ysonsListInt32 = ToYsonStringBufs(ysonStringsListInt32);

    auto logicalType = ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32));
    auto expectedDataType = std::make_shared<DB::DataTypeArray>(std::make_shared<DB::DataTypeNumber<i32>>());

    TComplexTypeFieldDescriptor descriptor(logicalType);
    ExpectTypeConversion(descriptor, expectedDataType);

    std::vector<DB::Field> expectedFields{
        DB::Array{DB::Field(42), DB::Field(57)},
        DB::Array{},
        DB::Array{DB::Field(58), DB::Field(124), DB::Field(99)},
        DB::Array{},
        DB::Array{DB::Field(-1)},
    };

    auto [anyUnversionedValues, anyUnversionedValuesOwner] = YsonStringBufsToAnyUnversionedValues(ysonsListInt32);
    auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(anyUnversionedValues, TColumnSchema(/*name*/ "", logicalType));

    ExpectDataConversion(descriptor, ysonsListInt32, expectedFields);
    ExpectDataConversion(descriptor, anyUnversionedValues, expectedFields);
    ExpectDataConversion(descriptor, ytColumn, expectedFields);
}

TEST_F(TYTToCHConversionTest, ListListInt32)
{
    std::vector<TString> ysonStringsListListInt32 = {
        "[[42;57];[-1]]",
        "[]",
        "[[];]",
        "",
        "[[];[];[1;2;]]",
    };
    auto ysonsListListInt32 = ToYsonStringBufs(ysonStringsListListInt32);

    auto logicalType = ListLogicalType(ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32)));
    auto expectedDataType = std::make_shared<DB::DataTypeArray>(std::make_shared<DB::DataTypeArray>(std::make_shared<DB::DataTypeNumber<i32>>()));

    TComplexTypeFieldDescriptor descriptor(logicalType);
    ExpectTypeConversion(descriptor, expectedDataType);

    std::vector<DB::Field> expectedFields{
        DB::Array{DB::Array{DB::Field(42), DB::Field(57)}, DB::Array{-1}},
        DB::Array{},
        DB::Array{DB::Field(DB::Array{})}, // Without explicit DB::Field, compiler thinks that it is a copy-constructor.
        DB::Array{},
        DB::Array{DB::Array{}, DB::Array{}, DB::Array{DB::Field(1), DB::Field(2)}},
    };

    auto [anyUnversionedValues, anyUnversionedValuesOwner] = YsonStringBufsToAnyUnversionedValues(ysonsListListInt32);
    auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(anyUnversionedValues, TColumnSchema(/*name*/ "", logicalType));

    ExpectDataConversion(descriptor, ysonsListListInt32, expectedFields);
    ExpectDataConversion(descriptor, anyUnversionedValues, expectedFields);
    ExpectDataConversion(descriptor, ytColumn, expectedFields);
}

TEST_F(TYTToCHConversionTest, ListAny)
{
    std::vector<TString> ysonStringsListAny = {
        "[#; 42; []; [[];[]]; x]",
        "[foo; 23; bar; {foo=bar}]",
        "[]",
    };
    auto ysonsListAny = ToYsonStringBufs(ysonStringsListAny);

    auto logicalType = ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Any));
    auto expectedDataType = std::make_shared<DB::DataTypeArray>(std::make_shared<DB::DataTypeString>());

    Settings_->Composite->DefaultYsonFormat = EExtendedYsonFormat::Text;

    TComplexTypeFieldDescriptor descriptor(logicalType);
    ExpectTypeConversion(descriptor, expectedDataType);

    std::vector<DB::Field> expectedFields{
        DB::Array{DB::Field("#"), DB::Field("42"), DB::Field("[]"), DB::Field("[[];[];]"), DB::Field("\"x\"")},
        DB::Array{DB::Field("\"foo\""), DB::Field("23"), DB::Field("\"bar\""), DB::Field("{\"foo\"=\"bar\";}")},
        DB::Array{},
    };

    auto [anyUnversionedValues, anyUnversionedValuesOwner] = YsonStringBufsToAnyUnversionedValues(ysonsListAny);
    auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(anyUnversionedValues, TColumnSchema(/*name*/ "", logicalType));

    ExpectDataConversion(descriptor, ysonsListAny, expectedFields);
    ExpectDataConversion(descriptor, anyUnversionedValues, expectedFields);
    ExpectDataConversion(descriptor, ytColumn, expectedFields);
}

TEST_F(TYTToCHConversionTest, OptionalListOptionalInt32)
{
    std::vector<TString> ysonStringsOptionalListOptionalInt32 = {
        "[#]",
        "",
        "[]",
        "[42]",
        "[#;58;12;#]",
    };
    auto ysonsOptionalListOptionalInt32 = ToYsonStringBufs(ysonStringsOptionalListOptionalInt32);

    auto logicalType = OptionalLogicalType(ListLogicalType(OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32))));
    auto expectedDataType = std::make_shared<DB::DataTypeArray>(std::make_shared<DB::DataTypeNullable>(std::make_shared<DB::DataTypeNumber<i32>>()));

    TComplexTypeFieldDescriptor descriptor(logicalType);
    ExpectTypeConversion(descriptor, expectedDataType);

    std::vector<DB::Field> expectedFields{
        DB::Array{DB::Field()},
        DB::Array{},
        DB::Array{},
        DB::Array{DB::Field(42)},
        DB::Array{DB::Field(), DB::Field(58), DB::Field(12), DB::Field()},
    };

    auto [anyUnversionedValues, anyUnversionedValuesOwner] = YsonStringBufsToAnyUnversionedValues(ysonsOptionalListOptionalInt32);
    auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(anyUnversionedValues, TColumnSchema(/*name*/ "", logicalType));

    ExpectDataConversion(descriptor, ysonsOptionalListOptionalInt32, expectedFields);
    ExpectDataConversion(descriptor, anyUnversionedValues, expectedFields);
    ExpectDataConversion(descriptor, ytColumn, expectedFields);

    Settings_->Composite->EnableComplexNullConverison = false;
    ExpectThrowOnDataConversion(descriptor, ysonsOptionalListOptionalInt32);
    ExpectThrowOnDataConversion(descriptor, anyUnversionedValues);
    ExpectThrowOnDataConversion(descriptor, ytColumn);
}

TEST_F(TYTToCHConversionTest, DictIntString)
{
    std::vector<TString> ysonStringsDictIntString = {
        "[[42; foo]; [27; bar]]",
        "[]",
        "[[-1; \"\"]]",
    };
    auto ysonsDictIntString = ToYsonStringBufs(ysonStringsDictIntString);

    auto logicalType = DictLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32), SimpleLogicalType(ESimpleLogicalValueType::String));
    auto expectedDataType = std::make_shared<DB::DataTypeMap>(
        std::make_shared<DB::DataTypeInt32>(), std::make_shared<DB::DataTypeString>()
    );

    TComplexTypeFieldDescriptor descriptor(logicalType);
    ExpectTypeConversion(descriptor, expectedDataType);

    std::vector<DB::Field> expectedFields{
        DB::Map{DB::Tuple{DB::Field(42), DB::Field("foo")}, DB::Tuple{DB::Field(27), DB::Field("bar")}},
        DB::Map{},
        DB::Map{DB::Tuple{DB::Field(-1), DB::Field("")}},
    };

    auto [anyUnversionedValues, anyUnversionedValuesOwner] = YsonStringBufsToAnyUnversionedValues(ysonsDictIntString);
    auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(anyUnversionedValues, TColumnSchema(/*name*/ "", logicalType));

    ExpectDataConversion(descriptor, ysonsDictIntString, expectedFields);
    ExpectDataConversion(descriptor, anyUnversionedValues, expectedFields);
    ExpectDataConversion(descriptor, ytColumn, expectedFields);
}

TEST_F(TYTToCHConversionTest, DictWithUnsupportedKeyType)
{
    std::vector<TString> ysonStrings = {
        "[[42; foo]; [27; bar]]",
        "[[#; empty]]",
        "[[-1; \"\"]]",
    };
    auto ysons = ToYsonStringBufs(ysonStrings);

    auto logicalType = DictLogicalType(OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32)), SimpleLogicalType(ESimpleLogicalValueType::String));
    auto expectedDataType = std::make_shared<DB::DataTypeArray>(
        std::make_shared<DB::DataTypeTuple>(
            std::vector<DB::DataTypePtr>{DB::makeNullable(std::make_shared<DB::DataTypeInt32>()), std::make_shared<DB::DataTypeString>()},
            std::vector<std::string>{"keys", "values"}
        )
    );

    TComplexTypeFieldDescriptor desctiptor(logicalType);
    ExpectTypeConversion(desctiptor, expectedDataType);

    std::vector<DB::Field> expectedFields{
        DB::Array{DB::Tuple{DB::Field(42), DB::Field("foo")}, DB::Tuple{DB::Field(27), DB::Field("bar")}},
        DB::Array{DB::Tuple{DB::Field(), DB::Field("empty")}},
        DB::Array{DB::Tuple{DB::Field(-1), DB::Field("")}},
    };

    auto [anyUnversionedValues, anyUnversionedValuesOwner] = YsonStringBufsToAnyUnversionedValues(ysons);
    auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(anyUnversionedValues, TColumnSchema(/*name*/ "", logicalType));

    ExpectDataConversion(desctiptor, ysons, expectedFields);
    ExpectDataConversion(desctiptor, anyUnversionedValues, expectedFields);
    ExpectDataConversion(desctiptor, ytColumn, expectedFields);
}

TEST_F(TYTToCHConversionTest, OptionalTupleInt32String)
{
    std::vector<TString> ysonStringsOptionalTupleInt32String = {
        "[42; xyz]",
        "#",
        "",
        "[-1; abc]",
    };
    auto ysonsOptionalTupleInt32String = ToYsonStringBufs(ysonStringsOptionalTupleInt32String);

    auto logicalType = OptionalLogicalType(TupleLogicalType({SimpleLogicalType(ESimpleLogicalValueType::Int32), SimpleLogicalType(ESimpleLogicalValueType::String)}));
    auto expectedDataType = std::make_shared<DB::DataTypeTuple>(std::vector<DB::DataTypePtr>{std::make_shared<DB::DataTypeNumber<i32>>(), std::make_shared<DB::DataTypeString>()});

    TComplexTypeFieldDescriptor descriptor(logicalType);
    ExpectTypeConversion(descriptor, expectedDataType);

    std::vector<DB::Field> expectedFields{
        DB::Tuple{DB::Field(42), DB::Field("xyz")},
        DB::Tuple{DB::Field(0), DB::Field("")},
        DB::Tuple{DB::Field(0), DB::Field("")},
        DB::Tuple{DB::Field(-1), DB::Field("abc")},
    };

    auto [anyUnversionedValues, anyUnversionedValuesOwner] = YsonStringBufsToAnyUnversionedValues(ysonsOptionalTupleInt32String);
    auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(anyUnversionedValues, TColumnSchema(/*name*/ "", logicalType));

    ExpectDataConversion(descriptor, ysonsOptionalTupleInt32String, expectedFields);
    ExpectDataConversion(descriptor, anyUnversionedValues, expectedFields);
    ExpectDataConversion(descriptor, ytColumn, expectedFields);

    Settings_->Composite->EnableComplexNullConverison = false;
    ExpectThrowOnDataConversion(descriptor, ysonsOptionalTupleInt32String);
    ExpectThrowOnDataConversion(descriptor, anyUnversionedValues);
    ExpectThrowOnDataConversion(descriptor, ytColumn);
}

TEST_F(TYTToCHConversionTest, OptionalStructInt32String)
{
    std::vector<TString> ysonStringsOptionalStructInt32String = {
        "{key=42;value=xyz}",
        "{key=42}",
        "{value=xyz}",
        "{}",
        "",
        "[27; asd]",
        "[27]",
        "[]",
    };
    auto ysonsOptionalStructInt32String = ToYsonStringBufs(ysonStringsOptionalStructInt32String);

    auto logicalType = OptionalLogicalType(StructLogicalType({
        TStructField{
            .Name = "key",
            .StableName = "key",
            .Type = SimpleLogicalType(ESimpleLogicalValueType::Int32),
        },
        TStructField{
            .Name = "value",
            .StableName = "value",
            .Type = SimpleLogicalType(ESimpleLogicalValueType::String),
        },
    }, /*removedFieldStableNames*/ {}));

    auto expectedDataType = std::make_shared<DB::DataTypeTuple>(
        std::vector<DB::DataTypePtr>{std::make_shared<DB::DataTypeNumber<i32>>(), std::make_shared<DB::DataTypeString>()},
        std::vector<std::string>{"key", "value"});

    TComplexTypeFieldDescriptor descriptor(logicalType);
    ExpectTypeConversion(descriptor, expectedDataType);

    std::vector<DB::Field> expectedFields{
        DB::Tuple{DB::Field(42), DB::Field("xyz")},
        DB::Tuple{DB::Field(42), DB::Field("")},
        DB::Tuple{DB::Field(0), DB::Field("xyz")},
        DB::Tuple{DB::Field(0), DB::Field("")},
        DB::Tuple{DB::Field(0), DB::Field("")},
        DB::Tuple{DB::Field(27), DB::Field("asd")},
        DB::Tuple{DB::Field(27), DB::Field("")},
        DB::Tuple{DB::Field(0), DB::Field("")},
    };

    auto [anyUnversionedValues, anyUnversionedValuesOwner] = YsonStringBufsToAnyUnversionedValues(ysonsOptionalStructInt32String);
    auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(anyUnversionedValues, TColumnSchema(/*name*/ "", logicalType));

    ExpectDataConversion(descriptor, ysonsOptionalStructInt32String, expectedFields);
    ExpectDataConversion(descriptor, anyUnversionedValues, expectedFields);
    ExpectDataConversion(descriptor, ytColumn, expectedFields);

    Settings_->Composite->EnableComplexNullConverison = false;
    ExpectThrowOnDataConversion(descriptor, ysonsOptionalStructInt32String);
    ExpectThrowOnDataConversion(descriptor, anyUnversionedValues);
    ExpectThrowOnDataConversion(descriptor, ytColumn);
}

TEST_F(TYTToCHConversionTest, Decimal)
{
    std::vector<TString> values = {
        "1.2",
        "123456.123",
        "999999.999",
        "-999999.999",
        "0.001",
        "0",
        "-1",
        "1234567.1234",
        "1234567890.12345",
        "123456789012345.12345",
        "12345678901234567890.12345",
        "1234567890123456789012345.12345",
        "123456789012345678901234567890.12345",
        "1234567890123456789012345.1234567890",
        "-123456789012345678901234567890.12345", // 35, 5
        "1234567890123456789012345678901.12345", // 36, 5,
        "-1234567890123456789012345678901234.123", // 37, 3
        "123456789012345678901234567890123.12345", // 38, 5
        "-123456789012345678901234567890123456.123", // 39, 3
        "-1234567890123456789012345678901234567890.321", // 43, 3
        "1234567890123456789012345678901234567890123456789012345678901234567890.321", // 73, 3
        "1234567890123456789012345678901234567890123456789012345678901234567890.12345", // 75, 5
        "1234567890123456789012345678901234567890123456789012345678901234567890123.321", // 76, 3
    };

    for (int precision : {5, 9, 10, 15, 18, 19, 30, 35, 36, 37, 38, 39, 55, 76}) {
        for (int scale : {3, 5, 10}) {
            if (scale >= precision) {
                continue;
            }

            auto logicalType = DecimalLogicalType(precision, scale);
            TComplexTypeFieldDescriptor descriptor(logicalType);

            std::vector<TString> ysonStrings;
            std::vector<DB::Field> expectedFields;

            for (const auto& value : values) {
                if (!IsDecimalRepresentable(value, precision, scale)) {
                    continue;
                }

                TString binary = TDecimal::TextToBinary(value, precision, scale);
                ysonStrings.emplace_back(ConvertToYsonString(binary).ToString());

                auto addDecimalField = [&]<typename DecimalType>(TString value) {
                    auto chValue = std::make_shared<DB::DataTypeDecimal<DecimalType>>(precision, scale)->parseFromString(value);
                    expectedFields.emplace_back(DB::DecimalField(chValue, scale));
                };

                if (precision <= static_cast<int>(DB::DecimalUtils::max_precision<DB::Decimal32>)) {
                    addDecimalField.operator()<DB::Decimal32>(value);
                } else if (precision <= static_cast<int>(DB::DecimalUtils::max_precision<DB::Decimal64>)) {
                    addDecimalField.operator()<DB::Decimal64>(value);
                } else if (precision <= static_cast<int>(DB::DecimalUtils::max_precision<DB::Decimal128>)) {
                    addDecimalField.operator()<DB::Decimal128>(value);
                } else if (precision <= static_cast<int>(DB::DecimalUtils::max_precision<DB::Decimal256>)) {
                    addDecimalField.operator()<DB::Decimal256>(value);
                } else {
                    YT_ABORT();
                }
            }
            YT_VERIFY(ysonStrings.size() > 0);

            auto ysons = ToYsonStringBufs(ysonStrings);
            auto [unversionedValues, unversionedValuesOwner] = YsonStringBufsToVariadicUnversionedValues(ysons);
            auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(unversionedValues, TColumnSchema(/*name*/ "", logicalType));

            for (const auto& value : unversionedValues) {
                if (value.Type != EValueType::Null) {
                    EXPECT_EQ(value.Type, EValueType::String);
                }
            }

            ExpectDataConversion(descriptor, ysons, expectedFields);
            ExpectDataConversion(descriptor, unversionedValues, expectedFields);
            ExpectDataConversion(descriptor, ytColumn, expectedFields);
        }
    }
}

// TODO(achulkov2, dakovalkov): I do not like the tests below. We are essentially reimplementing the conversion
// with TDecimal::ParseBinaryXX, so what is the point? They should be reimplemented using the same
// native CH-parsing approach as above. There is also a ton of copy and paste that should be
// eliminated.

// Mostly copy-pasted from TestDecimal.
TEST_F(TYTToCHConversionTest, OptionalDecimal)
{
    std::vector<TString> values = {
        "1.2",
        "123456.123",
        "999999.999",
        "-999999.999",
        "0.001",
        "0",
        "#",
        "-1",
        "1234567.1234",
        "1234567890.12345",
        "123456789012345.12345",
        "12345678901234567890.12345",
        "1234567890123456789012345.12345",
        "123456789012345678901234567890.12345",
        "1234567890123456789012345.1234567890",
        "#",
    };

    for (int precision : {5, 9, 10, 15, 18, 19, 30, 35}) {
        for (int scale : {3, 5, 10}) {
            if (scale >= precision) {
                continue;
            }

            auto logicalType = OptionalLogicalType(DecimalLogicalType(precision, scale));
            TComplexTypeFieldDescriptor descriptor(logicalType);

            std::vector<TString> ysonStrings;
            std::vector<DB::Field> expectedFields;

            for (const auto& value : values) {
                if (value == "#") {
                    ysonStrings.emplace_back(value);
                    expectedFields.emplace_back(DB::Null());
                } else {
                    if (!IsDecimalRepresentable(value, precision, scale)) {
                        continue;
                    }

                    TString binary = TDecimal::TextToBinary(value, precision, scale);
                    ysonStrings.emplace_back(ConvertToYsonString(binary).ToString());

                    if (precision <= 9) {
                        auto parsedValue = TDecimal::ParseBinary32(precision, binary);
                        expectedFields.emplace_back(DB::DecimalField(DB::Decimal32(parsedValue), scale));
                    } else if (precision <= 18) {
                        auto parsedValue = TDecimal::ParseBinary64(precision, binary);
                        expectedFields.emplace_back(DB::DecimalField(DB::Decimal64(parsedValue), scale));
                    } else {
                        auto ytValue = TDecimal::ParseBinary128(precision, binary);
                        DB::Decimal128 chValue;
                        std::memcpy(&chValue, &ytValue, sizeof(ytValue));
                        expectedFields.emplace_back(DB::DecimalField(chValue, scale));
                    }
                }
            }
            YT_VERIFY(ysonStrings.size() > 0);

            auto ysons = ToYsonStringBufs(ysonStrings);
            auto [unversionedValues, unversionedValuesOwner] = YsonStringBufsToVariadicUnversionedValues(ysons);
            auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(unversionedValues, TColumnSchema(/*name*/ "", logicalType));

            ExpectDataConversion(descriptor, ysons, expectedFields);
            ExpectDataConversion(descriptor, unversionedValues, expectedFields);
            ExpectDataConversion(descriptor, ytColumn, expectedFields);
        }
    }
}

// Mostly copy-pasted from TestDecimal.
TEST_F(TYTToCHConversionTest, ListDecimal)
{
    std::vector<TString> values = {
        "1.2",
        "123456.123",
        "999999.999",
        "-999999.999",
        "0.001",
        "0",
        "-1",
        "1234567.1234",
        "1234567890.12345",
        "123456789012345.12345",
        "12345678901234567890.12345",
        "1234567890123456789012345.12345",
        "123456789012345678901234567890.12345",
        "1234567890123456789012345.1234567890",
    };

    for (int precision : {5, 9, 10, 15, 18, 19, 30, 35}) {
        for (int scale : {3, 5, 10}) {
            if (scale >= precision) {
                continue;
            }

            auto logicalType = ListLogicalType(DecimalLogicalType(precision, scale));
            TComplexTypeFieldDescriptor descriptor(logicalType);

            std::vector<TString> ysonStrings;
            std::vector<DB::Field> expectedFields;

            for (const auto& value : values) {
                if (!IsDecimalRepresentable(value, precision, scale)) {
                    continue;
                }

                TString binary = TDecimal::TextToBinary(value, precision, scale);
                std::vector<TString> binaryArray = {binary,};
                ysonStrings.emplace_back(ConvertToYsonString(binaryArray).ToString());

                DB::Array fieldArray;

                if (precision <= 9) {
                    auto parsedValue = TDecimal::ParseBinary32(precision, binary);
                    fieldArray.emplace_back(DB::DecimalField(DB::Decimal32(parsedValue), scale));
                } else if (precision <= 18) {
                    auto parsedValue = TDecimal::ParseBinary64(precision, binary);
                    fieldArray.emplace_back(DB::DecimalField(DB::Decimal64(parsedValue), scale));
                } else {
                    auto ytValue = TDecimal::ParseBinary128(precision, binary);
                    DB::Decimal128 chValue;
                    std::memcpy(&chValue, &ytValue, sizeof(ytValue));
                    fieldArray.emplace_back(DB::DecimalField(chValue, scale));
                }

                expectedFields.emplace_back(std::move(fieldArray));
            }
            YT_VERIFY(ysonStrings.size() > 0);

            auto ysons = ToYsonStringBufs(ysonStrings);
            auto [unversionedValues, unversionedValuesOwner] = YsonStringBufsToVariadicUnversionedValues(ysons);
            auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(unversionedValues, TColumnSchema(/*name*/ "", logicalType));

            ExpectDataConversion(descriptor, ysons, expectedFields);
            ExpectDataConversion(descriptor, unversionedValues, expectedFields);
            ExpectDataConversion(descriptor, ytColumn, expectedFields);
        }
    }
}

TEST_F(TYTToCHConversionTest, AnyUpcast)
{
    // This is a pretty tricky scenario. Any column may be read from chunks originally
    // from the table having concrete type for this column. In this case we interpret
    // such column as Any, so we must transform concrete values into YSON strings.
    std::vector<TUnversionedValue> intValues = {MakeUnversionedInt64Value(42), MakeUnversionedInt64Value(-17)};
    std::vector<TUnversionedValue> stringValues = {MakeUnversionedStringValue("foo"), MakeUnversionedStringValue("bar")};
    std::vector<TUnversionedValue> doubleValues = {MakeUnversionedDoubleValue(3.14), MakeUnversionedDoubleValue(-2.71)};
    std::vector<TUnversionedValue> booleanValues = {MakeUnversionedBooleanValue(false), MakeUnversionedBooleanValue(true)};
    std::vector<TUnversionedValue> anyValues = {MakeUnversionedAnyValue("{a=1}"), MakeUnversionedAnyValue("[]")};

    Settings_->Composite->DefaultYsonFormat = EExtendedYsonFormat::Text;
    TColumnSchema int64ColumnSchema(/*name*/ "", SimpleLogicalType(ESimpleLogicalValueType::Int64));
    TColumnSchema int16ColumnSchema(/*name*/ "", SimpleLogicalType(ESimpleLogicalValueType::Int16));
    TColumnSchema stringColumnSchema(/*name*/ "", SimpleLogicalType(ESimpleLogicalValueType::String));
    TColumnSchema doubleColumnSchema(/*name*/ "", SimpleLogicalType(ESimpleLogicalValueType::Double));
    TColumnSchema booleanColumnSchema(/*name*/ "", SimpleLogicalType(ESimpleLogicalValueType::Boolean));
    TColumnSchema anyColumnSchema(/*name*/ "", SimpleLogicalType(ESimpleLogicalValueType::Any));

    auto [ytInt64Column, ytInt64ColumnOwner] = UnversionedValuesToYtColumn(intValues, int64ColumnSchema);
    auto [ytInt16Column, ytInt16ColumnOwner] = UnversionedValuesToYtColumn(intValues, int16ColumnSchema);
    auto [ytStringColumn, ytStringColumnOwner] = UnversionedValuesToYtColumn(stringValues, stringColumnSchema);
    auto [ytDoubleColumn, ytDoubleColumnOwner] = UnversionedValuesToYtColumn(doubleValues, doubleColumnSchema);
    auto [ytBooleanColumn, ytBooleanColumnOwner] = UnversionedValuesToYtColumn(booleanValues, booleanColumnSchema);
    auto [ytAnyColumn, ytAnyColumnOwner] = UnversionedValuesToYtColumn(anyValues, anyColumnSchema);

    TComplexTypeFieldDescriptor anyDescriptor(anyColumnSchema);

    ExpectTypeConversion(anyDescriptor, std::make_shared<DB::DataTypeString>());

    ExpectDataConversion(anyDescriptor, ytInt64Column, {DB::Field("42"), DB::Field("-17")});
    ExpectDataConversion(anyDescriptor, ytInt16Column, {DB::Field("42"), DB::Field("-17")});
    ExpectDataConversion(anyDescriptor, ytStringColumn, {DB::Field("\"foo\""), DB::Field("\"bar\"")});
    ExpectDataConversion(anyDescriptor, ytDoubleColumn, {DB::Field("3.14"), DB::Field("-2.71")});
    ExpectDataConversion(anyDescriptor, ytBooleanColumn, {DB::Field("%false"), DB::Field("%true")});
    ExpectDataConversion(anyDescriptor, ytAnyColumn, {DB::Field("{\"a\"=1;}"), DB::Field("[]")});
}

TEST_F(TYTToCHConversionTest, IntegerUpcast)
{
    // Similar as previous for integers, e.g. int16 -> int32.
    std::vector<TUnversionedValue> intValues = {MakeUnversionedInt64Value(42), MakeUnversionedInt64Value(-17)};

    Settings_->Composite->DefaultYsonFormat = EExtendedYsonFormat::Text;
    TColumnSchema int32ColumnSchema(/*name*/ "", SimpleLogicalType(ESimpleLogicalValueType::Int32));
    TColumnSchema int16ColumnSchema(/*name*/ "", SimpleLogicalType(ESimpleLogicalValueType::Int16));

    auto [ytInt16Column, ytInt16ColumnOwner] = UnversionedValuesToYtColumn(intValues, int16ColumnSchema);

    TComplexTypeFieldDescriptor int32Descriptor(int32ColumnSchema);

    ExpectTypeConversion(int32Descriptor, std::make_shared<DB::DataTypeInt32>());

    ExpectDataConversion<DB::ColumnInt32>(int32Descriptor, ytInt16Column, {DB::Field(42), DB::Field(-17)});
}

TEST_F(TYTToCHConversionTest, ReadOnlyConversions)
{
    std::vector<TColumnSchema> readOnlyColumnSchemas{
        TColumnSchema(
            /*name*/ "",
            OptionalLogicalType(OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Double)))),
        TColumnSchema(
            /*name*/ "",
            OptionalLogicalType(ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Uint8)))),
        TColumnSchema(
            /*name*/ "",
            SimpleLogicalType(ESimpleLogicalValueType::Json)),
        TColumnSchema(
            /*name*/ "",
            DictLogicalType(OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32)), SimpleLogicalType(ESimpleLogicalValueType::String))),
        TColumnSchema(
            /*name*/ "",
            AggregateStateLogicalType(EAggregateFunction::Min, SimpleLogicalType(ESimpleLogicalValueType::Uuid))),
    };
    for (const auto& columnSchema : readOnlyColumnSchemas) {
        TComplexTypeFieldDescriptor descriptor(columnSchema);
        EXPECT_THROW(TYTToCHColumnConverter(descriptor, Settings_, /*isReadConversions*/ false), std::exception)
            << Format("Conversion of %v did not throw", *columnSchema.LogicalType());
    }
}

TEST_F(TYTToCHConversionTest, RleDictionaryStringSlice)
{
    using TColumn = IUnversionedColumnarRowBatch::TColumn;

    const std::string binary("a\0b", 3);
    std::vector<ui32> offsets = {0, static_cast<ui32>(binary.size())};
    auto avgLength = PrepareDiffFromExpected(&offsets).first;
    TColumn dictionary;
    ReadColumnarStringValues(
        &dictionary,
        /*startIndex*/ 0,
        offsets.size(),
        avgLength,
        TRange(offsets),
        TRef(binary.data(), binary.size()));

    const std::vector<ui64> runStarts = {0, 3, 10, 12, 14};
    const std::vector<ui32> runIds = {1, 2, 0, 1, 2};
    auto logicalType = OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String));
    TColumn runs;
    ReadColumnarDictionary(
        &runs,
        &dictionary,
        IUnversionedColumnarRowBatch::GenerateDictionaryId(),
        logicalType,
        /*startIndex*/ 0,
        runIds.size(),
        TRange(runIds));

    std::vector<DB::Field> expected(5, DB::Field(binary));
    expected.insert(expected.end(), 2, DB::Field());
    expected.insert(expected.end(), 2, DB::Field(""));
    expected.insert(expected.end(), 5, DB::Field(binary));

    TComplexTypeFieldDescriptor descriptor(logicalType);
    for (int valueCount : {8, 14}) {
        SCOPED_TRACE(valueCount);

        TColumn column;
        column.Type = logicalType;
        ReadColumnarRle(&column, &runs, logicalType, /*startIndex*/ 5, valueCount, TRange(runStarts));

        std::vector<DB::Field> expectedSlice(expected.begin(), expected.begin() + valueCount);
        ExpectDataConversion(descriptor, &column, expectedSlice);
    }
}

TEST_F(TYTToCHConversionTest, FilterHintString)
{
    std::vector<TUnversionedValue> unversionedValues = {
        MakeUnversionedStringValue("foo"),
        MakeUnversionedStringValue("bar"),
        MakeUnversionedStringValue("baaaaaaaz"),
    };

    auto logicalType = SimpleLogicalType(ESimpleLogicalValueType::String);
    TColumnSchema columnSchemaRequired(/*name*/ "", logicalType);
    TColumnSchema columnSchemaOptional(/*name*/ "", OptionalLogicalType(logicalType));
    auto [ytColumnRequired, ytColumnRequiredOwner] = UnversionedValuesToYtColumn(unversionedValues, columnSchemaRequired);
    auto [ytColumnOptional, ytColumnOptionalOwner] = UnversionedValuesToYtColumn(unversionedValues, columnSchemaOptional);

    std::vector<DB::UInt8> filterHint = {1, 0, 1};
    std::vector<DB::Field> expectedFields = {"foo", "", "baaaaaaaz"};

    TComplexTypeFieldDescriptor requiredDescriptor(logicalType);
    TComplexTypeFieldDescriptor optionalDescriptor(OptionalLogicalType(logicalType));
    ExpectDataConversion(requiredDescriptor, ytColumnOptional, filterHint, expectedFields);
    ExpectDataConversion(optionalDescriptor, ytColumnRequired, filterHint, expectedFields);
}

TEST_F(TYTToCHConversionTest, FilterHintList)
{
    std::vector<TUnversionedValue> unversionedValues = {
        MakeUnversionedAnyValue("[1;2;3]"),
        MakeUnversionedAnyValue("[58;124;99]"),
        MakeUnversionedAnyValue("[-1]"),
    };

    auto logicalType = ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32));
    TColumnSchema columnSchema(/*name*/ "", logicalType);
    auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(unversionedValues, columnSchema);

    std::vector<DB::UInt8> filterHint = {1, 0, 1};
    std::vector<DB::Field> expectedFields{
        DB::Array{DB::Field(1), DB::Field(2), DB::Field(3)},
        DB::Array{},
        DB::Array{DB::Field(-1)},
    };

    TComplexTypeFieldDescriptor descriptor(logicalType);
    ExpectDataConversion(descriptor, ytColumn, filterHint, expectedFields);
}

TEST_F(TYTToCHConversionTest, FilterHintTuple)
{
    std::vector<TUnversionedValue> unversionedValues = {
        MakeUnversionedAnyValue("[42; xyz]"),
        MakeUnversionedAnyValue("[123; baaaaz]"),
        MakeUnversionedAnyValue("[-1; abc]"),
    };

    auto logicalType = TupleLogicalType({SimpleLogicalType(ESimpleLogicalValueType::Int32), SimpleLogicalType(ESimpleLogicalValueType::String)});
    TColumnSchema columnSchema(/*name*/ "", logicalType);
    auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(unversionedValues, columnSchema);

    std::vector<DB::UInt8> filterHint = {1, 0, 1};
    std::vector<DB::Field> expectedFields{
        DB::Tuple{DB::Field(42), DB::Field("xyz")},
        DB::Tuple{DB::Field(0), DB::Field("")},
        DB::Tuple{DB::Field(-1), DB::Field("abc")},
    };

    TComplexTypeFieldDescriptor descriptor(logicalType);
    ExpectDataConversion(descriptor, ytColumn, filterHint, expectedFields);
}

TEST_F(TYTToCHConversionTest, MinMaxAggregateStates)
{
    for (auto function : {EAggregateFunction::Min, EAggregateFunction::Max}) {
        SCOPED_TRACE(Format("%v", function));
        auto logicalType = AggregateStateLogicalType(function, SimpleLogicalType(ESimpleLogicalValueType::Int32));
        TComplexTypeFieldDescriptor descriptor(logicalType);
        std::vector<TString> ysons = {"#", "3"};
        auto ysonBufs = ToYsonStringBufs(ysons);
        auto [values, valuesOwner] = YsonStringBufsToVariadicUnversionedValues(ysonBufs);
        auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(values, TColumnSchema("state", logicalType));

        auto checkColumn = [] (DB::ColumnPtr column) {
            ASSERT_NE(dynamic_cast<const DB::ColumnAggregateFunction*>(column.get()), nullptr);
            ASSERT_EQ(column->size(), 2);
            auto emptyState = column->cloneEmpty();
            emptyState->insertDefault();
            EXPECT_EQ((*column)[0], (*emptyState)[0]);
            auto finalized = DB::ColumnAggregateFunction::convertToValues(DB::IColumn::mutate(std::move(column)));
            ExpectFields(*finalized, {DB::Field(0), DB::Field(3)});
        };

        auto check = [&] (const auto& input) {
            TYTToCHColumnConverter converter(descriptor, Settings_);
            EXPECT_EQ(converter.GetDataType()->getName(), Format("AggregateFunction(%lv, Int32)", function));
            converter.InitColumn();
            DoConsume(converter, input);
            checkColumn(converter.FlushColumn());
        };
        check(ysonBufs);
        check(values);
        check(ytColumn);

        auto listType = ListLogicalType(logicalType);
        auto listYson = "[" + ysons[0] + ";" + ysons[1] + "]";
        TYTToCHColumnConverter listReader(TComplexTypeFieldDescriptor(listType), Settings_);
        listReader.InitColumn();
        listReader.ConsumeYson(TYsonStringBuf(listYson));
        auto listColumn = listReader.FlushColumn();
        const auto* arrayColumn = dynamic_cast<const DB::ColumnArray*>(listColumn.get());
        ASSERT_NE(arrayColumn, nullptr);
        ASSERT_EQ(arrayColumn->size(), 1);
        checkColumn(arrayColumn->getDataPtr());

        auto optionalType = OptionalLogicalType(logicalType);
        EXPECT_THROW(TYTToCHColumnConverter(TComplexTypeFieldDescriptor(optionalType), Settings_, /*isReadConversions*/ false), std::exception);
        TYTToCHColumnConverter optionalReader(TComplexTypeFieldDescriptor(optionalType), Settings_);
        optionalReader.InitColumn();
        optionalReader.ConsumeYson(TYsonStringBuf("#"));
        auto stateYson = "[" + ysons[1] + "]";
        optionalReader.ConsumeYson(TYsonStringBuf(stateYson));
        checkColumn(optionalReader.FlushColumn());
    }
}

TEST_F(TYTToCHConversionTest, SumAndAvgAggregateStates)
{
    auto check = [&] (
        EAggregateFunction function,
        ESimpleLogicalValueType argumentType,
        TStringBuf chArgumentType,
        std::vector<TString> ysons,
        const std::vector<DB::Field>& expectedValues,
        const DB::Field& expectedMergedValue)
    {
        SCOPED_TRACE(Format("%v(%v)", function, argumentType));
        auto logicalType = AggregateStateLogicalType(function, SimpleLogicalType(argumentType));
        TComplexTypeFieldDescriptor descriptor(logicalType);
        auto ysonBufs = ToYsonStringBufs(ysons);
        auto [values, valuesOwner] = YsonStringBufsToVariadicUnversionedValues(ysonBufs);
        auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(values, TColumnSchema(/*name*/ "state", logicalType));

        auto checkInput = [&] (const auto& input) {
            TYTToCHColumnConverter converter(descriptor, Settings_);
            EXPECT_EQ(converter.GetDataType()->getName(), Format("AggregateFunction(%lv, %v)", function, chArgumentType));
            converter.InitColumn();
            DoConsume(converter, input);
            auto column = converter.FlushColumn();
            auto mergedColumn = column->cloneEmpty();
            auto& mergedState = dynamic_cast<DB::ColumnAggregateFunction&>(*mergedColumn);
            mergedState.insertDefault();
            for (i64 index = 0; index < std::ssize(*column); ++index) {
                mergedState.insertMergeFrom(*column, index);
            }
            auto merged = DB::ColumnAggregateFunction::convertToValues(std::move(mergedColumn));
            ExpectFields(*merged, {expectedMergedValue});

            auto finalized = DB::ColumnAggregateFunction::convertToValues(DB::IColumn::mutate(std::move(column)));
            ExpectFields(*finalized, expectedValues);
        };

        checkInput(ysonBufs);
        checkInput(values);
        checkInput(ytColumn);

        TYTToCHColumnConverter converter(descriptor, Settings_);
        converter.InitColumn();
        std::vector<DB::UInt8> filterHint(ysons.size(), /*value*/ 1);
        filterHint[0] = 0;
        converter.ConsumeYtColumn(*ytColumn, filterHint);
        auto filteredColumn = converter.FlushColumn();
        ASSERT_EQ(filteredColumn->size(), ysons.size());
        auto emptyState = filteredColumn->cloneEmpty();
        emptyState->insertDefault();
        EXPECT_EQ((*filteredColumn)[0], (*emptyState)[0]);

        auto finalized = DB::ColumnAggregateFunction::convertToValues(DB::IColumn::mutate(std::move(filteredColumn)));
        EXPECT_EQ((*finalized)[1], expectedValues[1]);
    };

    check(
        EAggregateFunction::Sum,
        ESimpleLogicalValueType::Int8,
        "Int8",
        {"300", "-500"},
        {DB::Field(300), DB::Field(-500)},
        DB::Field(-200));
    check(
        EAggregateFunction::Sum,
        ESimpleLogicalValueType::Uint8,
        "UInt8",
        {"5u", "600u"},
        {DB::Field(5u), DB::Field(600u)},
        DB::Field(605u));
    check(
        EAggregateFunction::Sum,
        ESimpleLogicalValueType::Float,
        "Float32",
        {"16777217.0", "0.5"},
        {DB::Field(16'777'217.0), DB::Field(0.5)},
        DB::Field(16'777'217.5));
    check(
        EAggregateFunction::Avg,
        ESimpleLogicalValueType::Int8,
        "Int8",
        {"[300;3]", "[130;1]"},
        {DB::Field(100.0), DB::Field(130.0)},
        DB::Field(107.5));
    check(
        EAggregateFunction::Avg,
        ESimpleLogicalValueType::Uint8,
        "UInt8",
        {"[600u;150]", "[155u;1]"},
        {DB::Field(4.0), DB::Field(155.0)},
        DB::Field(5.0));
    check(
        EAggregateFunction::Avg,
        ESimpleLogicalValueType::Float,
        "Float32",
        {"[16777217.0;1]", "[0.5;1]"},
        {DB::Field(16'777'217.0), DB::Field(0.5)},
        DB::Field(8'388'608.75));

    auto avgType = AggregateStateLogicalType(EAggregateFunction::Avg, SimpleLogicalType(ESimpleLogicalValueType::Int64));
    TYTToCHColumnConverter converter(TComplexTypeFieldDescriptor(avgType), Settings_);
    converter.InitColumn();
    EXPECT_THROW_WITH_SUBSTRING(converter.ConsumeYson(TYsonStringBuf("0")), "Cannot parse \"average aggregate state\"");
    EXPECT_THROW_WITH_SUBSTRING(converter.ConsumeYson(TYsonStringBuf("[0;1;2]")), "Cannot parse \"average aggregate state\"");
    EXPECT_THROW_WITH_SUBSTRING(converter.ConsumeYson(TYsonStringBuf("[0u;1]")), "average aggregate state sum");
    EXPECT_THROW_WITH_SUBSTRING(converter.ConsumeYson(TYsonStringBuf("[0;1u]")), "average aggregate state count");
    EXPECT_THROW_WITH_SUBSTRING(converter.ConsumeYson(TYsonStringBuf("[0;-1]")), "Average aggregate state count -1 is negative");
}

TEST_F(TYTToCHConversionTest, SumAggregateStateRejectsMismatchedYsonTokens)
{
    auto check = [&] (ESimpleLogicalValueType argumentType, TStringBuf yson) {
        SCOPED_TRACE(Format("%v", argumentType));
        auto logicalType = AggregateStateLogicalType(EAggregateFunction::Sum, SimpleLogicalType(argumentType));
        TYTToCHColumnConverter converter(TComplexTypeFieldDescriptor(logicalType), Settings_);
        converter.InitColumn();
        EXPECT_THROW_WITH_SUBSTRING(
            converter.ConsumeYson(TYsonStringBuf(yson)),
            "Cannot parse \"numeric aggregate state\"");
    };

    check(ESimpleLogicalValueType::Int8, "1u");
    check(ESimpleLogicalValueType::Uint8, "1");
    check(ESimpleLogicalValueType::Float, "1");
}

TEST_F(TYTToCHConversionTest, AggregateStateAvgColumnarNullBitmap)
{
    using TColumnarBatch = IUnversionedColumnarRowBatch;
    auto logicalType = AggregateStateLogicalType(EAggregateFunction::Avg, SimpleLogicalType(ESimpleLogicalValueType::Int64));

    const ui32 offsets[] = {0, 0};
    const ui8 nullBitmap = 1;
    TColumnarBatch::TColumn ytColumn{
        .StartIndex = 0,
        .ValueCount = 2,
        .Type = logicalType,
        .NullBitmap = TColumnarBatch::TBitmap{TRef::FromPod(nullBitmap)},
        .Values = TColumnarBatch::TValueBuffer{
            .BitWidth = 32,
            .ZigZagEncoded = true,
            .Data = TRef(offsets, sizeof(offsets)),
        },
        .Strings = TColumnarBatch::TStringBuffer{
            .AvgLength = 7,
            .Data = TRef::FromStringBuf("[300;3][130;1]"),
        },
    };

    TYTToCHColumnConverter converter(TComplexTypeFieldDescriptor(logicalType), Settings_);
    converter.InitColumn();
    converter.ConsumeYtColumn(ytColumn);
    auto column = converter.FlushColumn();
    ASSERT_EQ(std::ssize(*column), ytColumn.ValueCount);

    auto emptyState = column->cloneEmpty();
    emptyState->insertDefault();
    EXPECT_EQ((*column)[0], (*emptyState)[0]);

    auto finalized = DB::ColumnAggregateFunction::convertToValues(DB::IColumn::mutate(std::move(column)));
    EXPECT_EQ((*finalized)[1], DB::Field(130.0));
}

TEST_F(TYTToCHConversionTest, AggregateStateMinRleColumn)
{
    using TColumnarBatch = IUnversionedColumnarRowBatch;
    auto logicalType = AggregateStateLogicalType(EAggregateFunction::Min, SimpleLogicalType(ESimpleLogicalValueType::String));

    const ui64 runIndexes[] = {0, 750, 1500, 2250};
    const ui32 offsets[] = {0, 5, 5, 5};
    const ui8 nullBitmap = 4;
    TColumnarBatch::TColumn rleValues{
        .StartIndex = 0,
        .ValueCount = 4,
        .Type = logicalType,
        .NullBitmap = TColumnarBatch::TBitmap{TRef::FromPod(nullBitmap)},
        .Values = TColumnarBatch::TValueBuffer{
            .BitWidth = 32,
            .ZigZagEncoded = true,
            .Data = TRef(offsets, sizeof(offsets)),
        },
        .Strings = TColumnarBatch::TStringBuffer{
            .AvgLength = 3,
            .Data = TRef::FromStringBuf("aaacccddd"),
        },
    };
    TColumnarBatch::TColumn ytColumn{
        .StartIndex = 50,
        .ValueCount = 2500,
        .Type = logicalType,
        .Rle = TColumnarBatch::TRleEncoding{&rleValues},
        .Values = TColumnarBatch::TValueBuffer{
            .BitWidth = 64,
            .Data = TRef(runIndexes, sizeof(runIndexes)),
        },
    };
    std::vector<DB::UInt8> filterHint(ytColumn.ValueCount, 1);
    const auto emptyStringIndex = static_cast<i64>(runIndexes[1]) - ytColumn.StartIndex;
    const auto nullIndex = static_cast<i64>(runIndexes[2]) - ytColumn.StartIndex;
    const int filteredIndex = 1;
    filterHint[filteredIndex] = 0;

    TYTToCHColumnConverter converter(TComplexTypeFieldDescriptor(logicalType), Settings_);
    converter.InitColumn();
    converter.ConsumeYtColumn(ytColumn, filterHint);
    auto column = converter.FlushColumn();
    ASSERT_EQ(std::ssize(*column), ytColumn.ValueCount);
    auto emptyState = column->cloneEmpty();
    emptyState->insertDefault();
    EXPECT_NE((*column)[emptyStringIndex], (*emptyState)[0]);
    EXPECT_EQ((*column)[nullIndex], (*emptyState)[0]);
    EXPECT_EQ((*column)[filteredIndex], (*emptyState)[0]);

    auto finalized = DB::ColumnAggregateFunction::convertToValues(DB::IColumn::mutate(std::move(column)));

    std::vector<DB::Field> expected;
    const char* values[] = {"aaa", "", "", "ddd"};
    for (i64 index = 0; index < ytColumn.ValueCount; ++index) {
        expected.push_back(DB::Field(filterHint[index] ? values[(ytColumn.StartIndex + index) / 750] : ""));
    }
    ExpectFields(*finalized, expected);
}

TEST_F(TYTToCHConversionTest, AggregateStateNullAndVoid)
{
    for (auto function : {EAggregateFunction::Min, EAggregateFunction::Max}) {
        for (auto argumentType : {ESimpleLogicalValueType::Null, ESimpleLogicalValueType::Void}) {
            SCOPED_TRACE(Format("%v(%v)", function, argumentType));
            auto logicalType = AggregateStateLogicalType(function, SimpleLogicalType(argumentType));
            std::vector<TString> ysons = {"#", "[#]"};
            auto ysonBufs = ToYsonStringBufs(ysons);
            auto [values, valuesOwner] = YsonStringBufsToVariadicUnversionedValues(ysonBufs);
            auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(values, TColumnSchema("state", logicalType));
            auto check = [&] (const auto& input) {
                TYTToCHColumnConverter converter(TComplexTypeFieldDescriptor(logicalType), Settings_);
                converter.InitColumn();
                DoConsume(converter, input);
                auto column = converter.FlushColumn();
                auto finalized = DB::ColumnAggregateFunction::convertToValues(DB::IColumn::mutate(std::move(column)));
                ExpectFields(*finalized, {DB::Field(), DB::Field()});
                converter.InitColumn();
                EXPECT_EQ(converter.FlushColumn()->size(), 0);
            };
            check(ysonBufs);
            check(values);
            check(ytColumn);
        }
    }
}

TEST_F(TYTToCHConversionTest, AggregateStateArgumentTypes)
{
    auto check = [&] (const TLogicalTypePtr& logicalType, std::vector<TString> ysons, const std::vector<DB::Field>& expected) {
        auto ysonBufs = ToYsonStringBufs(ysons);
        auto [values, valuesOwner] = YsonStringBufsToVariadicUnversionedValues(ysonBufs);
        auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(values, TColumnSchema("state", logicalType));
        auto checkInput = [&] (const auto& input) {
            TYTToCHColumnConverter converter(TComplexTypeFieldDescriptor(logicalType), Settings_);
            converter.InitColumn();
            DoConsume(converter, input);
            auto column = converter.FlushColumn();
            ASSERT_EQ(column->size(), ysons.size());
            auto emptyState = column->cloneEmpty();
            emptyState->insertDefault();
            for (i64 index = 0; index < std::ssize(ysons); ++index) {
                EXPECT_EQ((*column)[index] == (*emptyState)[0], ysons[index] == "#");
            }
            auto finalized = DB::ColumnAggregateFunction::convertToValues(DB::IColumn::mutate(std::move(column)));
            ExpectFields(*finalized, expected);
        };
        checkInput(ysonBufs);
        checkInput(values);
        checkInput(ytColumn);
    };
    check(
        AggregateStateLogicalType(EAggregateFunction::Min, SimpleLogicalType(ESimpleLogicalValueType::String)),
        {"foo", "#", "bar"},
        {DB::Field("foo"), DB::Field(""), DB::Field("bar")});
    check(
        AggregateStateLogicalType(EAggregateFunction::Max, SimpleLogicalType(ESimpleLogicalValueType::Double)),
        {"3.5", "#", "-1.25"},
        {DB::Field(3.5), DB::Field(0.0), DB::Field(-1.25)});
    check(
        AggregateStateLogicalType(EAggregateFunction::Min, SimpleLogicalType(ESimpleLogicalValueType::Boolean)),
        {"%true", "#", "%false"},
        {DB::Field(1u), DB::Field(0u), DB::Field(0u)});
    check(
        AggregateStateLogicalType(EAggregateFunction::Min, SimpleLogicalType(ESimpleLogicalValueType::Float)),
        {"3.5", "#", "-1.25"},
        {DB::Field(3.5), DB::Field(0.0), DB::Field(-1.25)});
}

TEST_F(TYTToCHConversionTest, AggregateStateUuidAsYson)
{
    auto toYsonField = [this] (TYsonStringBuf yson) {
        auto convertedYson = ConvertToYsonStringExtendedFormat(
            yson,
            Settings_->Composite->DefaultYsonFormat);
        return DB::Field(std::string(convertedYson.AsStringBuf()));
    };

    for (auto function : {EAggregateFunction::Min, EAggregateFunction::Max}) {
        SCOPED_TRACE(Format("%v", function));
        auto logicalType = AggregateStateLogicalType(function, SimpleLogicalType(ESimpleLogicalValueType::Uuid));
        TComplexTypeFieldDescriptor descriptor(logicalType);
        std::vector<TString> ysons = {"\"0123456789abcdef\"", "#"};
        auto ysonBufs = ToYsonStringBufs(ysons);
        auto [values, valuesOwner] = YsonStringBufsToVariadicUnversionedValues(ysonBufs);
        auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(values, TColumnSchema("state", logicalType));
        std::vector<DB::Field> expectedFields = {toYsonField(ysonBufs[0]), toYsonField(ysonBufs[1])};
        ExpectTypeConversion(descriptor, std::make_shared<DB::DataTypeString>());
        ExpectDataConversion(descriptor, ysonBufs, expectedFields);
        ExpectDataConversion(descriptor, values, expectedFields);
        ExpectDataConversion(descriptor, ytColumn, expectedFields);

        auto optionalType = OptionalLogicalType(logicalType);
        TComplexTypeFieldDescriptor optionalDescriptor(optionalType);
        std::vector<TString> optionalYsons = {"#", "[#]", "[" + ysons[0] + "]"};
        auto optionalYsonBufs = ToYsonStringBufs(optionalYsons);
        auto [optionalValues, optionalValuesOwner] = YsonStringBufsToAnyUnversionedValues(optionalYsonBufs);
        auto [optionalColumn, optionalColumnOwner] = UnversionedValuesToYtColumn(
            optionalValues,
            TColumnSchema("state", optionalType));
        std::vector<DB::Field> optionalExpectedFields = {
            DB::Field(),
            toYsonField(optionalYsonBufs[1]),
            toYsonField(optionalYsonBufs[2]),
        };
        ExpectDataConversion(optionalDescriptor, optionalYsonBufs, optionalExpectedFields);
        ExpectDataConversion(optionalDescriptor, optionalValues, optionalExpectedFields);
        ExpectDataConversion(optionalDescriptor, optionalColumn, optionalExpectedFields);
    }
}

////////////////////////////////////////////////////////////////////////////////

class TBenchmarkYTToCHConversionTest
    : public ::testing::Test
{
public:
    void SetUp() override
    {
        if (GetEnv("SKIP_CHYT_CONVERSION_BENCHMARK_TESTS") != "") {
            GTEST_SKIP();
        }
        Settings_ = New<TConversionSettings>();
    }
protected:
    TConversionSettingsPtr Settings_;
};

TEST_F(TBenchmarkYTToCHConversionTest, StringConversionSpeedSmall)
{
    std::vector<TString> ysons;
    for (int i = 0; i < 10000; i++) {
        ysons.push_back("E" + ToString(i));
    }

    auto columnSchema = TColumnSchema(/*name*/ "", SimpleLogicalType(ESimpleLogicalValueType::String));
    TComplexTypeFieldDescriptor descriptor(columnSchema.LogicalType());

    auto anyYsons = ToYsonStringBufs(ysons);
    auto [anyUnversionedValues, anyUnversionedValuesOwner] = YsonStringBufsToAnyUnversionedValues(anyYsons);
    auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(anyUnversionedValues, columnSchema);

    TYTToCHColumnConverter converter(descriptor, Settings_);
    for (int i = 0; i < 10000; i++) {
        converter.InitColumn();
        converter.ConsumeYtColumn(*ytColumn);
        converter.FlushColumn();
    }
}

TEST_F(TBenchmarkYTToCHConversionTest, StringConversionSpeedMedium)
{
    std::vector<TString> ysons;
    for (int i = 0; i < 10000; i++) {
        ysons.push_back(TString{"E", 14} + ToString(i));
    }

    auto columnSchema = TColumnSchema(/*name*/ "", SimpleLogicalType(ESimpleLogicalValueType::String));
    TComplexTypeFieldDescriptor descriptor(columnSchema.LogicalType());

    auto anyYsons = ToYsonStringBufs(ysons);
    auto [anyUnversionedValues, anyUnversionedValuesOwner] = YsonStringBufsToAnyUnversionedValues(anyYsons);
    auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(anyUnversionedValues, columnSchema);

    TYTToCHColumnConverter converter(descriptor, Settings_);
    for (int i = 0; i < 10000; i++) {
        converter.InitColumn();
        converter.ConsumeYtColumn(*ytColumn);
        converter.FlushColumn();
    }
}

TEST_F(TBenchmarkYTToCHConversionTest, StringConversionSpeedBig)
{
    std::vector<TString> ysons;
    for (int i = 0; i < 10000; i++) {
        ysons.push_back("E" + ToString(i) + TString(256, 'f'));
    }

    auto columnSchema = TColumnSchema(/*name*/ "", SimpleLogicalType(ESimpleLogicalValueType::String));
    TComplexTypeFieldDescriptor descriptor(columnSchema.LogicalType());

    auto anyYsons = ToYsonStringBufs(ysons);
    auto [anyUnversionedValues, anyUnversionedValuesOwner] = YsonStringBufsToAnyUnversionedValues(anyYsons);
    auto [ytColumn, ytColumnOwner] = UnversionedValuesToYtColumn(anyUnversionedValues, columnSchema);

    TYTToCHColumnConverter converter(descriptor, Settings_);
    for (int i = 0; i < 10000; i++) {
        converter.InitColumn();
        converter.ConsumeYtColumn(*ytColumn);
        converter.FlushColumn();
    }
}

////////////////////////////////////////////////////////////////////////////////

TOwningKeyBound MakeBound(const TUnversionedValues& values, bool isInclusive, bool isUpper)
{
    TUnversionedOwningRowBuilder builder;
    for (const auto& value : values) {
        builder.AddValue(value);
    }

    return TOwningKeyBound::FromRow(builder.FinishRow(), isInclusive, isUpper);
}

TOwningKeyBound MakeLowerBound(const TUnversionedValues& values)
{
    return MakeBound(values, /*isInclusive*/ true, /*isUpper*/ false);
}

TOwningKeyBound MakeUpperBound(const TUnversionedValues& values)
{
    return MakeBound(values, /*isInclusive*/ false, /*isupper*/ true);
}

TTableSchema MakeDummySchema(const DB::DataTypes& types)
{
    std::vector<TColumnSchema> columnSchemas;
    columnSchemas.reserve(types.size());

    for (auto chType : types) {
        bool required = true;
        ESimpleLogicalValueType ytType;

        if (chType->getTypeId() == DB::TypeIndex::Nullable) {
            required = false;
            chType = DB::removeNullable(chType);
        }

        switch (chType->getTypeId()) {
            case DB::TypeIndex::Int64:
                ytType = ESimpleLogicalValueType::Int64;
                break;
            case DB::TypeIndex::UInt64:
                ytType = ESimpleLogicalValueType::Uint64;
                break;
            case DB::TypeIndex::String:
                ytType = ESimpleLogicalValueType::String;
                break;
            default:
                YT_ABORT();
        }

        auto& columnSchema = columnSchemas.emplace_back("dummy_name", ytType);
        columnSchema.SetRequired(required);
    }

    return TTableSchema(std::move(columnSchemas));
}

TEST(TKeyConversionTest, Basic)
{
    DB::DataTypes dataTypes = {
        std::make_shared<DB::DataTypeInt64>(),
        std::make_shared<DB::DataTypeString>(),
        std::make_shared<DB::DataTypeUInt64>(),
        std::make_shared<DB::DataTypeInt64>(),
    };
    auto schema = MakeDummySchema(dataTypes);

    auto lowerBound = MakeLowerBound({
        MakeUnversionedInt64Value(1),
        MakeUnversionedStringValue("test"),
        MakeUnversionedUint64Value(2)});
    auto upperBound = MakeUpperBound({
        MakeUnversionedInt64Value(10),
        MakeUnversionedStringValue("test2"),
        MakeUnversionedUint64Value(1)});

    auto chKeys = ToClickHouseKeys(lowerBound, upperBound, schema, dataTypes, 3, false);
    EXPECT_EQ(chKeys.MinKey, std::vector<DB::FieldRef>({1, "test", 2u}));
    EXPECT_EQ(chKeys.MaxKey, std::vector<DB::FieldRef>({10, "test2", 1u}));

    // Convert exclusive to inclusive.
    chKeys = ToClickHouseKeys(lowerBound, upperBound, schema, dataTypes, 3, true);
    EXPECT_EQ(chKeys.MinKey, std::vector<DB::FieldRef>({1, "test", 2u}));
    EXPECT_EQ(chKeys.MaxKey, std::vector<DB::FieldRef>({10, "test2", 0u}));

    // Upper bound is not always exclusive.
    chKeys = ToClickHouseKeys(lowerBound, upperBound, schema, dataTypes, 2, true);
    EXPECT_EQ(chKeys.MinKey, std::vector<DB::FieldRef>({1, "test"}));
    EXPECT_EQ(chKeys.MaxKey, std::vector<DB::FieldRef>({10, "test2"}));

    chKeys = ToClickHouseKeys(lowerBound, upperBound, schema, dataTypes, 1, true);
    EXPECT_EQ(chKeys.MinKey, std::vector<DB::FieldRef>({DB::FieldRef(1)}));
    EXPECT_EQ(chKeys.MaxKey, std::vector<DB::FieldRef>({DB::FieldRef(10)}));

    // Extending key.
    chKeys = ToClickHouseKeys(lowerBound, upperBound, schema, dataTypes, 4, true);
    EXPECT_EQ(chKeys.MinKey, std::vector<DB::FieldRef>({1, "test", 2u, std::numeric_limits<DB::Int64>::min()}));
    EXPECT_EQ(chKeys.MaxKey, std::vector<DB::FieldRef>({10, "test2", 0u, std::numeric_limits<DB::Int64>::max()}));

    chKeys = ToClickHouseKeys(lowerBound, upperBound, schema, dataTypes, 4, false);
    EXPECT_EQ(chKeys.MinKey, std::vector<DB::FieldRef>({1, "test", 2u, std::numeric_limits<DB::Int64>::min()}));
    EXPECT_EQ(chKeys.MaxKey, std::vector<DB::FieldRef>({10, "test2", 1u, std::numeric_limits<DB::Int64>::min()}));
}

//! An exclusive YT bound on a tz column must not exclude CH values that rows within the bound may have.
//! Several YT tz values (same instant, different timezones) may map to a single CH value.
TEST(TKeyConversionTest, TzExclusiveBounds)
{
    auto settings = New<TConversionSettings>();
    auto moscow = NTzTypes::GetTzIndex("Europe/Moscow");
    // Bounds are taken at (42 s, Moscow), while rows (42 s, tz with another id) may lie on both sides of them.
    auto tzValue = NTzTypes::MakeTzString<i64>(42'000'000, moscow);
    auto value = DB::DecimalField(DB::DateTime64(42'000'000), /*scale*/ 6);

    for (bool tzAsTuple : {false, true}) {
        TLogicalTypePtr type = SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp64);
        if (tzAsTuple) {
            type = TaggedLogicalType(TzAsTupleTag, std::move(type));
        }
        TTableSchema schema({TColumnSchema("k", type).SetSortOrder(ESortOrder::Ascending)});
        auto dataTypes = ToDataTypes(*schema.ToKeys(), settings);

        auto lowerBound = MakeBound({MakeUnversionedStringValue(tzValue)}, /*isInclusive*/ false, /*isUpper*/ false);
        auto upperBound = MakeBound({MakeUnversionedStringValue(tzValue)}, /*isInclusive*/ false, /*isUpper*/ true);

        for (bool tryMakeBoundsInclusive : {false, true}) {
            auto chKeys = ToClickHouseKeys(lowerBound, upperBound, schema, dataTypes, /*usedKeyColumnCount*/ 1, tryMakeBoundsInclusive);
            DB::Field minKey = chKeys.MinKey[0];
            DB::Field maxKey = chKeys.MaxKey[0];
            if (tzAsTuple) {
                // Tuples are compared as (value, tz), which matches the YT order, so the bounds may stay as is.
                auto tuple = DB::Field(DB::Tuple{DB::Field(value), DB::Field(static_cast<DB::UInt64>(moscow))});
                EXPECT_EQ(minKey, tuple) << tryMakeBoundsInclusive;
                EXPECT_EQ(maxKey, tuple) << tryMakeBoundsInclusive;
            } else {
                EXPECT_EQ(minKey, DB::Field(value)) << "lower, tryMakeBoundsInclusive = " << tryMakeBoundsInclusive;
                EXPECT_EQ(maxKey, DB::Field(value)) << "upper, tryMakeBoundsInclusive = " << tryMakeBoundsInclusive;
            }
        }
    }

    // A tz column read as a plain value does not restrict the following key columns.
    {
        TTableSchema schema({
            TColumnSchema("k", ESimpleLogicalValueType::TzTimestamp64).SetSortOrder(ESortOrder::Ascending),
            TColumnSchema("x", SimpleLogicalType(ESimpleLogicalValueType::Int64)).SetSortOrder(ESortOrder::Ascending),
        });
        auto dataTypes = ToDataTypes(*schema.ToKeys(), settings);

        auto bound = TUnversionedValues{MakeUnversionedStringValue(tzValue), MakeUnversionedInt64Value(5)};
        for (bool isInclusive : {false, true}) {
            auto lowerBound = MakeBound(bound, isInclusive, /*isUpper*/ false);
            auto upperBound = MakeBound(bound, isInclusive, /*isUpper*/ true);
            auto chKeys = ToClickHouseKeys(lowerBound, upperBound, schema, dataTypes, /*usedKeyColumnCount*/ 2, /*tryMakeBoundsInclusive*/ true);
            EXPECT_EQ(chKeys.MinKey, std::vector<DB::FieldRef>({DB::Field(value), std::numeric_limits<DB::Int64>::min()})) << isInclusive;
            EXPECT_EQ(chKeys.MaxKey, std::vector<DB::FieldRef>({DB::Field(value), std::numeric_limits<DB::Int64>::max()})) << isInclusive;
        }
    }
}

TEST(TKeyConversionTest, OptionalTzTupleNullBound)
{
    auto type = TaggedLogicalType(TzAsTupleTag, OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp64)));
    TTableSchema schema({TColumnSchema("k", type).SetSortOrder(ESortOrder::Ascending)});
    auto dataTypes = ToDataTypes(schema, New<TConversionSettings>());
    auto lower = MakeBound({MakeUnversionedNullValue()}, /*isInclusive*/ true, /*isUpper*/ false);
    auto upper = MakeBound({MakeUnversionedNullValue()}, /*isInclusive*/ true, /*isUpper*/ true);

    auto chKeys = ToClickHouseKeys(lower, upper, schema, dataTypes, /*usedKeyColumnCount*/ 1);
    DB::Field nullTuple = DB::Tuple{DB::Field(), DB::Field()};
    EXPECT_EQ(DB::Field(chKeys.MinKey.front()), nullTuple);
    EXPECT_EQ(DB::Field(chKeys.MaxKey.front()), nullTuple);
}

TEST(TKeyConversionTest, Nulls)
{
    DB::DataTypes dataTypes = {
        DB::makeNullable(std::make_shared<DB::DataTypeInt64>()),
        DB::makeNullable(std::make_shared<DB::DataTypeInt64>()),
        DB::makeNullable(std::make_shared<DB::DataTypeUInt64>()),
    };
    auto schema = MakeDummySchema(dataTypes);

    // Different prefix
    {
        auto lowerBound = MakeLowerBound({
            MakeUnversionedInt64Value(1),
            MakeUnversionedNullValue(),
            MakeUnversionedUint64Value(10)});
        auto upperBound = MakeUpperBound({
            MakeUnversionedInt64Value(10),
            MakeUnversionedNullValue(),
            MakeUnversionedUint64Value(22)});

        auto chKeys = ToClickHouseKeys(lowerBound, upperBound, schema, dataTypes, 3, true);
        EXPECT_EQ(chKeys.MinKey, std::vector<DB::FieldRef>({
            1,
            DB::NEGATIVE_INFINITY,
            10u}));
        EXPECT_EQ(chKeys.MaxKey, std::vector<DB::FieldRef>({
            10,
            DB::NEGATIVE_INFINITY,
            21u}));
    }
    // Same prefix
    {
        auto lowerBound = MakeLowerBound({
            MakeUnversionedInt64Value(1),
            MakeUnversionedNullValue(),
            MakeUnversionedUint64Value(10)});
        auto upperBound = MakeUpperBound({
            MakeUnversionedInt64Value(1),
            MakeUnversionedNullValue(),
            MakeUnversionedUint64Value(22)});

        auto chKeys = ToClickHouseKeys(lowerBound, upperBound, schema, dataTypes, 3, true);
        EXPECT_EQ(chKeys.MinKey, std::vector<DB::FieldRef>({
            1,
            DB::NEGATIVE_INFINITY,
            10u}));
        EXPECT_EQ(chKeys.MaxKey, std::vector<DB::FieldRef>({
            1,
            DB::NEGATIVE_INFINITY,
            21u}));
    }
    // Minimum value
    {
        auto lowerBound = MakeLowerBound({
            MakeUnversionedInt64Value(1),
            MakeUnversionedInt64Value(std::numeric_limits<DB::Int64>::min()),
            MakeUnversionedUint64Value(10)});
        auto upperBound = MakeUpperBound({
            MakeUnversionedInt64Value(10),
            MakeUnversionedInt64Value(std::numeric_limits<DB::Int64>::min()),
            MakeUnversionedUint64Value(22)});

        auto chKeys = ToClickHouseKeys(lowerBound, upperBound, schema, dataTypes, 3, true);
        EXPECT_EQ(chKeys.MinKey, std::vector<DB::FieldRef>({
            1,
            std::numeric_limits<DB::Int64>::min(),
            10u}));
        EXPECT_EQ(chKeys.MaxKey, std::vector<DB::FieldRef>({
            10,
            std::numeric_limits<DB::Int64>::min(),
            21u}));
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST(TKeyConversionTest, LowCardinality)
{
    TTableSchema schema;

    {
        std::vector<TColumnSchema> columnSchemas;
        columnSchemas.reserve(2);

        auto& column1 = columnSchemas.emplace_back("dummy_name", ESimpleLogicalValueType::Int64);
        column1.SetRequired(true);
        columnSchemas.push_back(column1);
        auto& column2 = columnSchemas.back();
        column2.SetLogicalType(TaggedLogicalType(LowCardinalityTag, column2.LogicalType()));

        schema = TTableSchema(std::move(columnSchemas));
    }

    DB::DataTypes dataTypes = {
        std::make_shared<DB::DataTypeInt64>(),
        std::make_shared<DB::DataTypeLowCardinality>(std::make_shared<DB::DataTypeInt64>()),
    };

    auto lowerBound = MakeBound(
        {MakeUnversionedInt64Value(5)},
        /*isInclusive=*/false,
        /*isUpper=*/false);
    auto upperBound = MakeUpperBound({MakeUnversionedInt64Value(10)});

    auto chKeys = ToClickHouseKeys(
        lowerBound,
        upperBound,
        schema,
        dataTypes,
        /*usedKeyColumnCount*/ 2,
        /*tryMakeBoundsInclusive*/ false);
    YT_TLOG_DEBUG("Computed CH key bounds")
        .WithFormat("MinKey", "%v %v", chKeys.MinKey[0], chKeys.MinKey[1])
        .WithFormat("MaxKey", "%v %v", chKeys.MaxKey[0], chKeys.MaxKey[1]);
    EXPECT_EQ(chKeys.MinKey, std::vector<DB::FieldRef>({DB::Field(5L), DB::Field(std::numeric_limits<DB::Int64>::max())}));
    EXPECT_EQ(chKeys.MaxKey, std::vector<DB::FieldRef>({DB::Field(10L), DB::Field(std::numeric_limits<DB::Int64>::min())}));

    upperBound = MakeBound(
        {MakeUnversionedInt64Value(10), MakeUnversionedInt64Value(5),},
        /*isInclusive=*/false,
        /*isUpper=*/true);

    lowerBound = MakeBound(
        {MakeUnversionedInt64Value(5), MakeUnversionedInt64Value(10),},
        /*isInclusive=*/false,
        /*isUpper=*/false);

    chKeys = ToClickHouseKeys(
        lowerBound,
        upperBound,
        schema,
        dataTypes,
        /*usedKeyColumnCount*/ 2,
        /*tryMakeBoundsInclusive*/ true);
    YT_TLOG_DEBUG("Computed CH key bounds")
        .WithFormat("MinKey", "%v %v", chKeys.MinKey[0], chKeys.MinKey[1])
        .WithFormat("MaxKey", "%v %v", chKeys.MaxKey[0], chKeys.MaxKey[1]);
    EXPECT_EQ(chKeys.MaxKey, std::vector<DB::FieldRef>({DB::Field(10L), DB::Field(4L)}));
    EXPECT_EQ(chKeys.MinKey, std::vector<DB::FieldRef>({DB::Field(5L), DB::Field(11L)}));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NClickHouseServer
