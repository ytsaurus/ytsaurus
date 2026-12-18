#include <yt/yt/core/test_framework/framework.h>

#include <yt/chyt/server/ch_to_yt_converter.h>
#include <yt/chyt/server/custom_data_types.h>
#include <yt/chyt/server/config.h>
#include <yt/chyt/server/yt_to_ch_column_converter.h>

#include <yt/yt/ytlib/table_client/helpers.h>

#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/helpers.h>

#include <yt/yt/library/decimal/decimal.h>

#include <yt/yt/library/tz_types/tz_types.h>

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/IColumn.h>

#include <Core/Field.h>
#include <Core/Types.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDate32.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeInterval.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/IDataType.h>

#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>

#include <library/cpp/iterator/functools.h>
#include <library/cpp/yson/writer.h>

#include <cmath>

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

DB::ColumnPtr MakeColumn(DB::DataTypePtr dataType, std::vector<DB::Field> fields)
{
    auto column = dataType->createColumn();
    for (auto& field : fields) {
        column->insert(std::move(field));
    }
    return column;
}

std::vector<TStringBuf> ToStringBufs(std::vector<TString>& ysonStrings)
{
    std::vector<TStringBuf> result;
    result.reserve(ysonStrings.size());
    for (const auto& ysonString : ysonStrings) {
        result.emplace_back(ysonString);
    }

    return result;
}

class TDefaultTimezoneGuard
{
public:
    explicit TDefaultTimezoneGuard(std::string timezone)
        : DefaultTimezone_{DateLUT::instance().getTimeZone()}
    {
        DateLUT::setDefaultTimezone(std::move(timezone));
    }

    ~TDefaultTimezoneGuard()
    {
        DateLUT::setDefaultTimezone(DefaultTimezone_);
    }

private:
    const std::string DefaultTimezone_;
};

////////////////////////////////////////////////////////////////////////////////

class TCHToYTConversionTest
    : public ::testing::Test
{
public:
    void SetUp() override
    {
        Settings_ = New<TConversionSettings>();
    }

    std::vector<TUnversionedValue> ExpectConversion(
        DB::ColumnPtr column,
        TLogicalTypePtr expectedLogicalType,
        std::vector<TStringBuf> expectedValueYsons)
    {
        EXPECT_EQ(*expectedLogicalType, *Converter_->GetLogicalType());
        std::vector<TUnversionedValue> expectedValues;
        for (const auto& yson : expectedValueYsons) {
            expectedValues.push_back(MakeUnversionedValue(yson));
        }
        auto actualValueRange = Converter_->ConvertColumnToUnversionedValues(column);
        std::vector<TUnversionedValue> actualValues(actualValueRange.begin(), actualValueRange.end());
        EXPECT_THAT(actualValues, ::testing::ElementsAreArray(expectedValues));
        return actualValues;
    }

    void ExpectYsonConversion(
        DB::ColumnPtr column,
        TLogicalTypePtr expectedLogicalType,
        std::vector<TStringBuf> expectedValueYsons)
    {
        EXPECT_EQ(*expectedLogicalType, *Converter_->GetLogicalType());
        std::vector<INodePtr> expectedNodes;
        for (const auto& yson : expectedValueYsons) {
            expectedNodes.emplace_back(ConvertToNode(TYsonStringBuf(TStringBuf(yson.data(), yson.size()))));
        }
        auto actualValueRange = Converter_->ConvertColumnToUnversionedValues(column);
        std::vector<INodePtr> actualNodes;
        for (const auto& actualValue : actualValueRange) {
            ASSERT_EQ(EValueType::Composite, actualValue.Type);
            actualNodes.emplace_back(ConvertToNode(TYsonStringBuf(actualValue.AsStringBuf())));
        }
        ASSERT_EQ(expectedNodes.size(), actualNodes.size());
        int index = 0;
        for (const auto& [expectedNode, actualNode] : Zip(expectedNodes, actualNodes)) {
            EXPECT_TRUE(AreNodesEqual(expectedNode, actualNode))
                << "Yson strings define different nodes at index " << index << ":" << std::endl
                << "  expected: " << ConvertToYsonString(expectedNode, EYsonFormat::Text).AsStringBuf() << std::endl
                << "  actual: " << ConvertToYsonString(actualNode, EYsonFormat::Text).AsStringBuf() << std::endl;
            index++;
        }
    }

protected:
    TConversionSettingsPtr Settings_;
    std::optional<TCHToYTConverter> Converter_;

private:
    const TRowBufferPtr RowBuffer_ = New<TRowBuffer>();

    TUnversionedValue MakeUnversionedValue(TStringBuf yson)
    {
        return TryDecodeUnversionedAnyValue(MakeUnversionedAnyValue(yson), RowBuffer_);
    }
};

TEST_F(TCHToYTConversionTest, SumAndAvgAggregateStates)
{
    struct TCase
    {
        ESimpleLogicalValueType ArgumentType;
        TStringBuf Sum;
        TStringBuf Zero;
    };

    for (auto function : {EAggregateFunction::Sum, EAggregateFunction::Avg}) {
        for (auto [argumentType, sum, zero] : {
            TCase{ESimpleLogicalValueType::Int8, "-10000000000", "0"},
            TCase{ESimpleLogicalValueType::Uint16, "18446744073709551615u", "0u"},
            TCase{ESimpleLogicalValueType::Float, "1.5", "0.0"},
        }) {
            SCOPED_TRACE(Format("%v(%v)", function, argumentType));
            auto logicalType = AggregateStateLogicalType(function, SimpleLogicalType(argumentType));
            TYTToCHColumnConverter reader(TComplexTypeFieldDescriptor(logicalType), Settings_, /*isReadConversions*/ false);
            reader.InitColumn();
            auto yson = function == EAggregateFunction::Sum
                ? TString(sum)
                : Format("[%v;%v]", sum, std::numeric_limits<i64>::max());
            reader.ConsumeYson(TYsonStringBuf(yson));
            reader.ConsumeNulls(1);
            auto column = reader.FlushColumn();
            Converter_.emplace(reader.GetDataType(), Settings_);

            if (function == EAggregateFunction::Sum) {
                ExpectConversion(column, logicalType, {yson, zero});
            } else {
                auto emptyState = Format("[%v;0]", zero);
                ExpectYsonConversion(column, logicalType, {yson, emptyState});
            }
        }
    }
}

TEST_F(TCHToYTConversionTest, NestedAvgAggregateStates)
{
    auto logicalType = ListLogicalType(AggregateStateLogicalType(
        EAggregateFunction::Avg,
        SimpleLogicalType(ESimpleLogicalValueType::Int8)));
    TYTToCHColumnConverter reader(TComplexTypeFieldDescriptor(logicalType), Settings_, /*isReadConversions*/ false);
    reader.InitColumn();
    const std::vector<TStringBuf> ysonValues = {
        "[[300;3];[0;0]]",
        "[]",
        "[[-280;4]]",
    };
    for (const auto& yson : ysonValues) {
        reader.ConsumeYson(TYsonStringBuf(yson));
    }

    Converter_.emplace(reader.GetDataType(), Settings_);
    ExpectYsonConversion(reader.FlushColumn(), logicalType, ysonValues);
}

TEST_F(TCHToYTConversionTest, TaggedLogicalTypesForSupportedNativeTypes)
{
    Settings_->Composite->AnnotateResultSchemaWithNativeTypes = true;

    auto tagged = [] (std::string tag, TLogicalTypePtr element) {
        return TaggedLogicalType(std::move(tag), std::move(element));
    };
    auto simple = [&] (std::string tag, ESimpleLogicalValueType element) {
        return tagged(std::move(tag), SimpleLogicalType(element));
    };

    const std::vector<std::pair<std::string, TLogicalTypePtr>> expectedTypes{
        {"Int8", simple("Int8", ESimpleLogicalValueType::Int8)},
        {"Int16", simple("Int16", ESimpleLogicalValueType::Int16)},
        {"Int32", simple("Int32", ESimpleLogicalValueType::Int32)},
        {"Int64", simple("Int64", ESimpleLogicalValueType::Int64)},
        {"UInt8", simple("UInt8", ESimpleLogicalValueType::Uint8)},
        {"UInt16", simple("UInt16", ESimpleLogicalValueType::Uint16)},
        {"UInt32", simple("UInt32", ESimpleLogicalValueType::Uint32)},
        {"UInt64", simple("UInt64", ESimpleLogicalValueType::Uint64)},
        {"Float32", simple("Float32", ESimpleLogicalValueType::Float)},
        {"Float64", simple("Float64", ESimpleLogicalValueType::Double)},
        {"Bool", simple("Bool", ESimpleLogicalValueType::Boolean)},
        {"String", simple("String", ESimpleLogicalValueType::String)},
        {"Date", simple("Date", ESimpleLogicalValueType::Date)},
        {"Date32", simple("Date32", ESimpleLogicalValueType::Date32)},
        {"DateTime", simple("DateTime", ESimpleLogicalValueType::Datetime)},
        {"DateTime64(0)", simple("DateTime64(0)", ESimpleLogicalValueType::Datetime64)},
        {"DateTime64(6)", simple("DateTime64(6)", ESimpleLogicalValueType::Timestamp64)},
        {"IntervalMicrosecond", simple("IntervalMicrosecond", ESimpleLogicalValueType::Interval64)},
        {"Decimal(9, 2)", tagged("Decimal(9, 2)", DecimalLogicalType(9, 2))},
        {"Decimal(18, 2)", tagged("Decimal(18, 2)", DecimalLogicalType(18, 2))},
        {"Decimal(35, 2)", tagged("Decimal(35, 2)", DecimalLogicalType(35, 2))},
        {"Enum8('value' = 1)", simple("Enum8('value' = 1)", ESimpleLogicalValueType::String)},
        {"Enum16('value' = 1)", simple("Enum16('value' = 1)", ESimpleLogicalValueType::String)},
        {"IPv4", simple("IPv4", ESimpleLogicalValueType::String)},
        {"IPv6", simple("IPv6", ESimpleLogicalValueType::String)},
        {"Nullable(Int8)", tagged("Nullable", OptionalLogicalType(simple("Int8", ESimpleLogicalValueType::Int8)))},
        {"Array(UInt8)", tagged("Array", ListLogicalType(simple("UInt8", ESimpleLogicalValueType::Uint8)))},
        {"Tuple(UInt8, String)", tagged("Tuple", TupleLogicalType({
            simple("UInt8", ESimpleLogicalValueType::Uint8),
            simple("String", ESimpleLogicalValueType::String),
        }))},
        {"LowCardinality(String)", tagged("LowCardinality", simple("String", ESimpleLogicalValueType::String))},
        {"Map(Int32, String)", tagged("Map", DictLogicalType(
            simple("Int32", ESimpleLogicalValueType::Int32),
            simple("String", ESimpleLogicalValueType::String)))},
    };

    for (const auto& [nativeType, expectedType] : expectedTypes) {
        auto dataType = DB::DataTypeFactory::instance().get(nativeType);
        TCHToYTConverter converter({dataType}, Settings_);
        EXPECT_EQ(*expectedType, *converter.GetLogicalType())
            << "ClickHouse type: " << nativeType;
    }

    const std::vector<std::pair<std::tuple<std::string, TLogicalTypePtr>, TLogicalTypePtr>> expectedTypesWithHints{
        {{"Date",          SimpleLogicalType(ESimpleLogicalValueType::TzDate)},        simple("Date", ESimpleLogicalValueType::TzDate)},
        {{"Date32",        SimpleLogicalType(ESimpleLogicalValueType::TzDate32)},      simple("Date32", ESimpleLogicalValueType::TzDate32)},
        {{"DateTime",      SimpleLogicalType(ESimpleLogicalValueType::TzDatetime)},    simple("DateTime", ESimpleLogicalValueType::TzDatetime)},
        {{"DateTime64(0)", SimpleLogicalType(ESimpleLogicalValueType::Datetime64)},    simple("DateTime64(0)", ESimpleLogicalValueType::Datetime64)},
        {{"DateTime64(0)", SimpleLogicalType(ESimpleLogicalValueType::TzDatetime64)},  simple("DateTime64(0)", ESimpleLogicalValueType::TzDatetime64)},
        {{"DateTime64(6)", SimpleLogicalType(ESimpleLogicalValueType::Timestamp)},     simple("DateTime64(6)", ESimpleLogicalValueType::Timestamp)},
        {{"DateTime64(6)", SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp)},   simple("DateTime64(6)", ESimpleLogicalValueType::TzTimestamp)},
        {{"DateTime64(6)", SimpleLogicalType(ESimpleLogicalValueType::Timestamp64)},   simple("DateTime64(6)", ESimpleLogicalValueType::Timestamp64)},
        {{"DateTime64(6)", SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp64)}, simple("DateTime64(6)", ESimpleLogicalValueType::TzTimestamp64)},
    };
    for (const auto& [nativeTypeWithHint, expectedType] : expectedTypesWithHints) {
        auto nativeType = std::get<0>(nativeTypeWithHint);
        auto hint = std::get<1>(nativeTypeWithHint);
        auto dataType = DB::DataTypeFactory::instance().get(nativeType);
        TCHToYTConverter converter(dataType, Settings_, hint);
        EXPECT_EQ(*expectedType, *converter.GetLogicalType())
            << "ClickHouse type: " << nativeType;
    }
}

TEST_F(TCHToYTConversionTest, TaggedLogicalTypesForParameterizedUnsupportedNativeTypes)
{
    Settings_->Composite->AnnotateResultSchemaWithNativeTypes = true;
    Settings_->Composite->ConvertUnsupportedTypesToString = true;

    const std::vector<std::pair<std::string, std::string>> nativeTypes{
        {"DateTime64(3, 'Asia/Istanbul')", "DateTime64(3, 'Asia/Istanbul')"},
        {"Variant(UInt64, String, Array(UInt64))", "Variant(Array(UInt64), String, UInt64)"},
    };

    for (const auto& [nativeType, expectedTag] : nativeTypes) {
        auto dataType = DB::DataTypeFactory::instance().get(nativeType);
        TCHToYTConverter converter({dataType}, Settings_);
        auto expectedType = TaggedLogicalType(
            expectedTag,
            SimpleLogicalType(ESimpleLogicalValueType::String));
        EXPECT_EQ(*expectedType, *converter.GetLogicalType())
            << "ClickHouse type: " << nativeType;
    }
}

TEST_F(TCHToYTConversionTest, UsesFamilyNameForOversizedNativeTypeTag)
{
    Settings_->Composite->AnnotateResultSchemaWithNativeTypes = true;
    auto dataType = DB::DataTypeFactory::instance().get(
        "Enum16('" + std::string(MaxColumnNameLength, 'x') + "' = 1)");
    TCHToYTConverter converter(dataType, Settings_);
    auto logicalType = converter.GetLogicalType();

    EXPECT_NO_THROW(ValidateLogicalType(TComplexTypeFieldDescriptor(logicalType)));
    EXPECT_EQ(
        *TaggedLogicalType("Enum16", SimpleLogicalType(ESimpleLogicalValueType::String)),
        *logicalType);
}

TEST_F(TCHToYTConversionTest, MinMaxAggregateStates)
{
    struct TCase
    {
        ESimpleLogicalValueType ArgumentType;
        TStringBuf Default;
        TStringBuf Value;
    };

    for (auto function : {EAggregateFunction::Min, EAggregateFunction::Max}) {
        for (const auto& [argumentType, defaultValue, value] : {
            TCase{ESimpleLogicalValueType::Int32, "0", "-50"},
            TCase{ESimpleLogicalValueType::Boolean, "%false", "%true"},
            TCase{ESimpleLogicalValueType::Float, "0.0", "1.5"},
            TCase{ESimpleLogicalValueType::Utf8, "\"\"", "\"value\""},
            TCase{ESimpleLogicalValueType::String, "\"\"", "\"a string long enough for an arena allocation, with a \\x00 in it\""},
            TCase{ESimpleLogicalValueType::Date32, "0", "-10"},
            TCase{ESimpleLogicalValueType::Interval, "0", "17"},
        }) {
            SCOPED_TRACE(Format("%v(%v)", function, argumentType));
            auto logicalType = AggregateStateLogicalType(function, SimpleLogicalType(argumentType));
            TYTToCHColumnConverter reader(TComplexTypeFieldDescriptor(logicalType), Settings_, /*isReadConversions*/ false);
            reader.InitColumn();
            reader.ConsumeYson(TYsonStringBuf(defaultValue));
            reader.ConsumeNulls(/*count*/ 1);
            reader.ConsumeYson(TYsonStringBuf(value));
            Converter_.emplace(reader.GetDataType(), Settings_, logicalType);
            ExpectConversion(reader.FlushColumn(), logicalType, {defaultValue, "#", value});
        }
    }
}

TEST_F(TCHToYTConversionTest, NullAndVoidAggregateStates)
{
    for (auto function : {EAggregateFunction::Min, EAggregateFunction::Max}) {
        for (auto argumentType : {ESimpleLogicalValueType::Null, ESimpleLogicalValueType::Void}) {
            SCOPED_TRACE(Format("%v(%v)", function, argumentType));
            auto logicalType = AggregateStateLogicalType(function, SimpleLogicalType(argumentType));
            TYTToCHColumnConverter reader(TComplexTypeFieldDescriptor(logicalType), Settings_, /*isReadConversions*/ false);
            reader.InitColumn();
            reader.ConsumeNulls(/*count*/ 1);
            Converter_.emplace(reader.GetDataType(), Settings_, logicalType);
            ExpectYsonConversion(reader.FlushColumn(), logicalType, {"#"});
        }
    }
}

TEST_F(TCHToYTConversionTest, Int16)
{
    auto dataType = std::make_shared<DB::DataTypeInt16>();

    auto column = MakeColumn(dataType, {
        DB::Int16(42),
        DB::Int16(-17),
        std::numeric_limits<DB::Int16>::max(),
        std::numeric_limits<DB::Int16>::min()
    });

    std::vector<TStringBuf> expectedValueYsons = {
        "42",
        "-17",
        "32767",
        "-32768",
    };

    Converter_.emplace(dataType, Settings_);

    ExpectConversion(column, SimpleLogicalType(ESimpleLogicalValueType::Int16), expectedValueYsons);
}

TEST_F(TCHToYTConversionTest, Boolean)
{
    auto dataType = GetDataTypeBoolean();

    auto validColumn = MakeColumn(dataType, {
        DB::UInt8(0),
        DB::UInt8(1),
    });

    auto invalidColumn = MakeColumn(dataType, {
        DB::UInt8(2),
    });

    std::vector<TStringBuf> expectedValueYsons = {
        "%false",
        "%true",
    };

    Converter_.emplace(dataType, Settings_);

    ExpectConversion(validColumn, SimpleLogicalType(ESimpleLogicalValueType::Boolean), expectedValueYsons);
    EXPECT_THROW(Converter_->ConvertColumnToUnversionedValues(invalidColumn), std::exception);
}

TEST_F(TCHToYTConversionTest, Float32)
{
    auto dataType = std::make_shared<DB::DataTypeFloat32>();

    auto column = MakeColumn(dataType, {
        DB::Float32(1.25),
        DB::Float32(-32),
    });

    std::vector<TStringBuf> expectedValueYsons = {
        "1.25",
        "-32.0",
    };

    Converter_.emplace(dataType, Settings_);

    ExpectConversion(column, SimpleLogicalType(ESimpleLogicalValueType::Float), expectedValueYsons);
}

TEST_F(TCHToYTConversionTest, String)
{
    auto dataType = std::make_shared<DB::DataTypeString>();

    auto column = MakeColumn(dataType, {
        DB::String("YT"),
        DB::String("rules"),
    });

    std::vector<TStringBuf> expectedValueYsons = {
        "\"YT\"",
        "\"rules\"",
    };

    Converter_.emplace(dataType, Settings_);

    auto actualValues = ExpectConversion(column, SimpleLogicalType(ESimpleLogicalValueType::String), expectedValueYsons);
    EXPECT_EQ(actualValues[0].Data.String, column->getDataAt(0).data);
    EXPECT_EQ(actualValues[1].Data.String, column->getDataAt(1).data);
}

TEST_F(TCHToYTConversionTest, Interval)
{
    auto dataType = std::make_shared<DB::DataTypeInterval>(DB::IntervalKind::Kind::Microsecond);

    auto column = MakeColumn(dataType, {
        DB::Int64(42),
        DB::Int64(-17),
        DB::Int64(123456789),
        DB::Int64(-987654321),
    });

    std::vector<TStringBuf> expectedValueYsons = {
        "42",
        "-17",
        "123456789",
        "-987654321",
    };

    Converter_.emplace(dataType, Settings_);

    ExpectConversion(column, SimpleLogicalType(ESimpleLogicalValueType::Interval64), expectedValueYsons);
}

TEST_F(TCHToYTConversionTest, Date)
{
    auto dataTypeDate = std::make_shared<DB::DataTypeDate>();
    auto columnDate = MakeColumn(dataTypeDate, {
        DB::UInt16(0),
        DB::UInt16(42),
        DB::UInt16(100),
        DB::UInt16(12345),
    });

    std::vector<TStringBuf> expectedValuesDate = {
        "0u",
        "42u",
        "100u",
        "12345u",
    };

    Converter_.emplace(dataTypeDate, Settings_);
    ExpectConversion(columnDate, SimpleLogicalType(ESimpleLogicalValueType::Date), expectedValuesDate);

    auto dataTypeDate32 = std::make_shared<DB::DataTypeDate32>();
    auto columnDate32 = MakeColumn(dataTypeDate32, {
        DB::Int32(0),
        DB::Int32(42),
        DB::Int32(100),
        DB::Int32(-12345),
        DB::Int32(12345),
    });
    std::vector<TStringBuf> expectedValuesDate32 = {
        "0",
        "42",
        "100",
        "-12345",
        "12345",
    };

    Converter_.emplace(dataTypeDate32, Settings_);
    ExpectConversion(columnDate32, SimpleLogicalType(ESimpleLogicalValueType::Date32), expectedValuesDate32);
}

TEST_F(TCHToYTConversionTest, DateTime64)
{
    std::vector<ui64> expectedUnsignedValues = {
        0,
        42,
        100,
        12345,
        123456,
    };
    std::vector<i64> expectedSignedValues = {
        -42,
        -100,
        -12345,
        -123456,
    };
    expectedSignedValues.insert(
        expectedSignedValues.end(),
        expectedUnsignedValues.begin(),
        expectedUnsignedValues.end()
    );

    std::vector<TString> ysonUnsignedStrings;
    for (const auto& value : expectedUnsignedValues) {
        ysonUnsignedStrings.emplace_back(ConvertToYsonString(value).ToString());
    }
    std::vector<TString> ysonSignedStrings;
    for (const auto& value : expectedSignedValues) {
        ysonSignedStrings.emplace_back(ConvertToYsonString(value).ToString());
    }

    auto expectedUnsignedYsons = ToStringBufs(ysonUnsignedStrings);
    auto expectedSignedYsons = ToStringBufs(ysonSignedStrings);

    struct TTypeAndHint
    {
        bool UseHint;
        ESimpleLogicalValueType LogicalValueType;
    };
    auto testAsType = [&] (
        int scale,
        TTypeAndHint expectedType,
        auto expectedValues,
        std::vector<TStringBuf> expectedYsons)
    {
        std::vector<DB::Field> fields;
        for (const auto& value : expectedValues) {
            DB::DateTime64 chValue = value;
            fields.emplace_back(DB::DecimalField(chValue, scale));
        }

        auto dataType = std::make_shared<DB::DataTypeDateTime64>(scale);
        auto column = MakeColumn(dataType, fields);
        auto expectedLogicalType = SimpleLogicalType(expectedType.LogicalValueType);
        auto typeHint = expectedType.UseHint ? expectedLogicalType : nullptr;

        Converter_.emplace(dataType, Settings_, typeHint);
        ExpectConversion(column, expectedLogicalType, expectedYsons);
    };

    testAsType(0, {/*UseHint*/ false, ESimpleLogicalValueType::Datetime64},  expectedSignedValues,   expectedSignedYsons);
    testAsType(0, {/*UseHint*/ true,  ESimpleLogicalValueType::Datetime64},  expectedSignedValues,   expectedSignedYsons);

    testAsType(6, {/*UseHint*/ false, ESimpleLogicalValueType::Timestamp64}, expectedSignedValues,   expectedSignedYsons);
    testAsType(6, {/*UseHint*/ true,  ESimpleLogicalValueType::Timestamp64}, expectedSignedValues,   expectedSignedYsons);
    testAsType(6, {/*UseHint*/ true,  ESimpleLogicalValueType::Timestamp},   expectedUnsignedValues, expectedUnsignedYsons);

    auto invalidDateTimeDataType = std::make_shared<DB::DataTypeDateTime64>(3);
    EXPECT_THROW(Converter_.emplace(invalidDateTimeDataType, Settings_), std::exception);
}

TEST_F(TCHToYTConversionTest, DateTimeTypesWithoutExplicitTimezone)
{
    const std::vector<std::pair<std::string, ESimpleLogicalValueType>> cases{
        {"Date", ESimpleLogicalValueType::Date},
        {"Date32", ESimpleLogicalValueType::Date32},
        {"DateTime", ESimpleLogicalValueType::Datetime},
        {"DateTime64(0)", ESimpleLogicalValueType::Datetime64},
        {"DateTime64(6)", ESimpleLogicalValueType::Timestamp64},
    };

    for (const auto& [nativeType, expectedType] : cases) {
        auto dataType = DB::DataTypeFactory::instance().get(nativeType);
        TCHToYTConverter converter({dataType}, Settings_);
        EXPECT_EQ(*SimpleLogicalType(expectedType), *converter.GetLogicalType())
            << "ClickHouse type: " << nativeType;
    }
}

TEST_F(TCHToYTConversionTest, DateTimeTypesWithExplicitTimezone)
{
    const std::vector<std::pair<std::string, ESimpleLogicalValueType>> cases{
        {"DateTime('Europe/Moscow')", ESimpleLogicalValueType::TzDatetime},
        {"DateTime64(0, 'Europe/Moscow')", ESimpleLogicalValueType::TzDatetime64},
        {"DateTime64(6, 'Europe/Moscow')", ESimpleLogicalValueType::TzTimestamp64},
    };

    for (const auto& [nativeType, expectedType] : cases) {
        auto dataType = DB::DataTypeFactory::instance().get(nativeType);
        TCHToYTConverter converter({dataType}, Settings_);
        EXPECT_EQ(*SimpleLogicalType(expectedType), *converter.GetLogicalType())
            << "ClickHouse type: " << nativeType;
    }
}

TEST_F(TCHToYTConversionTest, DateTimeTypesWithLogicalTypeHints)
{
    const std::vector<std::pair<std::string, ESimpleLogicalValueType>> cases{
        {"Date", ESimpleLogicalValueType::TzDate},
        {"Date32", ESimpleLogicalValueType::TzDate32},
        {"DateTime", ESimpleLogicalValueType::TzDatetime},
        {"DateTime64(0)", ESimpleLogicalValueType::Datetime64},
        {"DateTime64(0)", ESimpleLogicalValueType::TzDatetime64},
        {"DateTime64(6)", ESimpleLogicalValueType::Timestamp},
        {"DateTime64(6)", ESimpleLogicalValueType::TzTimestamp},
        {"DateTime64(6)", ESimpleLogicalValueType::Timestamp64},
        {"DateTime64(6)", ESimpleLogicalValueType::TzTimestamp64},
    };

    for (const auto& [nativeType, hintType] : cases) {
        auto dataType = DB::DataTypeFactory::instance().get(nativeType);
        auto hint = SimpleLogicalType(hintType);
        TCHToYTConverter converter(dataType, Settings_, hint);
        EXPECT_EQ(*hint, *converter.GetLogicalType())
            << "ClickHouse type: " << nativeType
            << ", hint type id: " << static_cast<int>(hintType);
    }
}

TEST_F(TCHToYTConversionTest, DateTimeValuesWithExplicitTimezone)
{
    const std::string timezone = "Europe/Moscow";

    {
        auto dataType = std::make_shared<DB::DataTypeDateTime>(timezone);
        auto column = MakeColumn(dataType, {DB::UInt32(42)});
        TStringStream outputStream;
        ::NYson::TYsonWriter writer(&outputStream, NYson::EYsonFormat::Binary);
        writer.OnStringScalar(NTzTypes::MakeTzString<ui32>(42, timezone));
        std::vector<TString> expectedYsons({outputStream.Str()});

        Converter_.emplace(dataType, Settings_);
        ExpectConversion(
            column,
            SimpleLogicalType(ESimpleLogicalValueType::TzDatetime),
            ToStringBufs(expectedYsons));
    }

    {
        auto dataType = std::make_shared<DB::DataTypeDateTime64>(0, timezone);
        auto column = MakeColumn(dataType, {DB::DecimalField(DB::DateTime64(42), 0)});
        TStringStream outputStream;
        ::NYson::TYsonWriter writer(&outputStream, NYson::EYsonFormat::Binary);
        writer.OnStringScalar(NTzTypes::MakeTzString<i64>(42, timezone));
        std::vector<TString> expectedYsons({outputStream.Str()});

        Converter_.emplace(dataType, Settings_);
        ExpectConversion(
            column,
            SimpleLogicalType(ESimpleLogicalValueType::TzDatetime64),
            ToStringBufs(expectedYsons));
    }

    {
        auto dataType = std::make_shared<DB::DataTypeDateTime64>(6, timezone);
        auto column = MakeColumn(dataType, {DB::DecimalField(DB::DateTime64(42), 6)});
        TStringStream outputStream;
        ::NYson::TYsonWriter writer(&outputStream, NYson::EYsonFormat::Binary);
        writer.OnStringScalar(NTzTypes::MakeTzString<i64>(42, timezone));
        std::vector<TString> expectedYsons({outputStream.Str()});

        Converter_.emplace(dataType, Settings_);
        ExpectConversion(
            column,
            SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp64),
            ToStringBufs(expectedYsons));
    }
}

TEST_F(TCHToYTConversionTest, DateTimeValuesWithLogicalTypeHints)
{
    TDefaultTimezoneGuard timezoneGuard("Europe/Moscow");
    const std::string timezone = "Europe/Moscow";

    {
        auto dataType = std::make_shared<DB::DataTypeDate>();
        auto column = MakeColumn(dataType, {DB::UInt16(42)});
        TStringStream outputStream;
        ::NYson::TYsonWriter writer(&outputStream, NYson::EYsonFormat::Binary);
        writer.OnStringScalar(NTzTypes::MakeTzString<ui16>(42, timezone));
        std::vector<TString> expectedYsons({outputStream.Str()});

        Converter_.emplace(
            dataType,
            Settings_,
            SimpleLogicalType(ESimpleLogicalValueType::TzDate));
        ExpectConversion(
            column,
            SimpleLogicalType(ESimpleLogicalValueType::TzDate),
            ToStringBufs(expectedYsons));
    }

    {
        auto dataType = std::make_shared<DB::DataTypeDate32>();
        auto column = MakeColumn(dataType, {DB::Int32(-42)});
        TStringStream outputStream;
        ::NYson::TYsonWriter writer(&outputStream, NYson::EYsonFormat::Binary);
        writer.OnStringScalar(NTzTypes::MakeTzString<i32>(-42, timezone));
        std::vector<TString> expectedYsons({outputStream.Str()});

        Converter_.emplace(
            dataType,
            Settings_,
            SimpleLogicalType(ESimpleLogicalValueType::TzDate32));
        ExpectConversion(
            column,
            SimpleLogicalType(ESimpleLogicalValueType::TzDate32),
            ToStringBufs(expectedYsons));
    }

    {
        auto dataType = std::make_shared<DB::DataTypeDateTime>();
        auto column = MakeColumn(dataType, {DB::UInt32(42)});
        TStringStream outputStream;
        ::NYson::TYsonWriter writer(&outputStream, NYson::EYsonFormat::Binary);
        writer.OnStringScalar(NTzTypes::MakeTzString<ui32>(42, timezone));
        std::vector<TString> expectedYsons({outputStream.Str()});

        Converter_.emplace(
            dataType,
            Settings_,
            SimpleLogicalType(ESimpleLogicalValueType::TzDatetime));
        ExpectConversion(
            column,
            SimpleLogicalType(ESimpleLogicalValueType::TzDatetime),
            ToStringBufs(expectedYsons));
    }

    {
        auto dataType = std::make_shared<DB::DataTypeDateTime64>(0);
        auto column = MakeColumn(dataType, {DB::DecimalField(DB::DateTime64(-42), 0)});
        TStringStream outputStream;
        ::NYson::TYsonWriter writer(&outputStream, NYson::EYsonFormat::Binary);
        writer.OnStringScalar(NTzTypes::MakeTzString<i64>(-42, timezone));
        std::vector<TString> expectedYsons({outputStream.Str()});

        Converter_.emplace(
            dataType,
            Settings_,
            SimpleLogicalType(ESimpleLogicalValueType::TzDatetime64));
        ExpectConversion(
            column,
            SimpleLogicalType(ESimpleLogicalValueType::TzDatetime64),
            ToStringBufs(expectedYsons));
    }

    {
        auto dataType = std::make_shared<DB::DataTypeDateTime64>(0, timezone);
        auto column = MakeColumn(dataType, {DB::DecimalField(DB::DateTime64(42), 0)});
        TStringStream outputStream;
        ::NYson::TYsonWriter writer(&outputStream, NYson::EYsonFormat::Binary);
        writer.OnStringScalar(NTzTypes::MakeTzString<i64>(42, timezone));
        std::vector<TString> expectedYsons({outputStream.Str()});

        Converter_.emplace(
            dataType,
            Settings_,
            SimpleLogicalType(ESimpleLogicalValueType::TzDatetime64));
        ExpectConversion(
            column,
            SimpleLogicalType(ESimpleLogicalValueType::TzDatetime64),
            ToStringBufs(expectedYsons));
    }

    {
        auto dataType = std::make_shared<DB::DataTypeDateTime64>(6);
        auto column = MakeColumn(dataType, {DB::DecimalField(DB::DateTime64(42), 6)});
        TStringStream outputStream;
        ::NYson::TYsonWriter writer(&outputStream, NYson::EYsonFormat::Binary);
        writer.OnStringScalar(NTzTypes::MakeTzString<ui64>(42, timezone));
        std::vector<TString> expectedYsons({outputStream.Str()});

        Converter_.emplace(
            dataType,
            Settings_,
            SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp));
        ExpectConversion(
            column,
            SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp),
            ToStringBufs(expectedYsons));
    }

    {
        auto dataType = std::make_shared<DB::DataTypeDateTime64>(6, timezone);
        auto column = MakeColumn(dataType, {DB::DecimalField(DB::DateTime64(-42), 6)});
        TStringStream outputStream;
        ::NYson::TYsonWriter writer(&outputStream, NYson::EYsonFormat::Binary);
        writer.OnStringScalar(NTzTypes::MakeTzString<i64>(-42, timezone));
        std::vector<TString> expectedYsons({outputStream.Str()});

        Converter_.emplace(
            dataType,
            Settings_,
            SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp64));
        ExpectConversion(
            column,
            SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp64),
            ToStringBufs(expectedYsons));
    }
}

TEST_F(TCHToYTConversionTest, DateTime64TuplesWithTzTypeHints)
{
    auto testAsType = [&] <class T> (int scale, ESimpleLogicalValueType logicalValueType, T secondValue) {
        SCOPED_TRACE(Format("%lv", logicalValueType));

        auto dataType = std::make_shared<DB::DataTypeTuple>(DB::DataTypes{
            std::make_shared<DB::DataTypeDateTime64>(scale),
            std::make_shared<DB::DataTypeUInt16>(),
        });
        const std::pair<T, std::string_view> values[] = {
            {42, "Europe/Moscow"},
            {secondValue, "America/New_York"},
        };

        std::vector<DB::Field> fields;
        std::vector<TString> expectedYsons;
        for (const auto& [timestamp, timezone] : values) {
            fields.emplace_back(DB::Tuple{
                DB::DecimalField(DB::DateTime64(timestamp), scale),
                DB::UInt16(NTzTypes::GetTzIndex(timezone)),
            });
            expectedYsons.emplace_back(ConvertToYsonString(NTzTypes::MakeTzString(timestamp, timezone)).ToString());
        }

        auto logicalType = SimpleLogicalType(logicalValueType);
        Converter_.emplace(dataType, Settings_, logicalType);
        ExpectConversion(MakeColumn(dataType, {fields.front()}), logicalType, {expectedYsons.front()});
        ExpectConversion(MakeColumn(dataType, std::move(fields)), logicalType, ToStringBufs(expectedYsons));
    };

    testAsType(0, ESimpleLogicalValueType::TzDatetime64,  i64(-1234));
    testAsType(6, ESimpleLogicalValueType::TzTimestamp64, i64(-1'234'567));
    testAsType(6, ESimpleLogicalValueType::TzTimestamp,   ui64(1'234'567));
}

TEST_F(TCHToYTConversionTest, NullableDateTime64TupleWithTzTypeHint)
{
    auto dataType = DB::DataTypeFactory::instance().get("Tuple(Nullable(DateTime64(6)), Nullable(UInt16))");
    auto logicalType = OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp64));
    const std::string timezone = "Europe/Moscow";
    auto value = DB::Tuple{
        DB::DecimalField(DB::DateTime64(42), 6),
        DB::UInt16(NTzTypes::GetTzIndex(timezone)),
    };
    auto nullValue = DB::Tuple{DB::Field(), DB::Field()};
    auto tzString = NTzTypes::MakeTzString<i64>(42, timezone);
    auto valueYson = ConvertToYsonString(tzString);

    Converter_.emplace(dataType, Settings_, logicalType);
    ExpectConversion(
        MakeColumn(dataType, {value, nullValue}),
        logicalType,
        {valueYson.AsStringBuf(), "#"});

    auto arrayDataType = std::make_shared<DB::DataTypeArray>(dataType);
    auto arrayLogicalType = ListLogicalType(logicalType);
    auto arrayYson = ConvertToYsonString(std::vector<std::optional<std::string>>{tzString, std::nullopt, tzString});
    Converter_.emplace(arrayDataType, Settings_, arrayLogicalType);
    ExpectYsonConversion(
        MakeColumn(arrayDataType, {DB::Array{value, nullValue, value}}),
        arrayLogicalType,
        {arrayYson.AsStringBuf()});
}

TEST_F(TCHToYTConversionTest, NullableTzTimestampTupleSkipsNegativePayload)
{
    auto dateTimeType = std::make_shared<DB::DataTypeDateTime64>(/*scale*/ 6);
    auto timezoneType = std::make_shared<DB::DataTypeUInt16>();
    auto dataType = std::make_shared<DB::DataTypeTuple>(DB::DataTypes{
        DB::makeNullable(dateTimeType),
        DB::makeNullable(timezoneType),
    });
    auto logicalType = OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp));

    DB::ColumnUInt8::Ptr nullMap = DB::ColumnUInt8::create(/*n*/ 1, /*x*/ 1);
    auto column = DB::ColumnTuple::create(DB::Columns{
        DB::ColumnNullable::create(
            MakeColumn(dateTimeType, {DB::DecimalField(DB::DateTime64(-1), /*scale*/ 6)}),
            nullMap),
        DB::ColumnNullable::create(
            MakeColumn(timezoneType, {DB::UInt16(0)}),
            nullMap),
    });

    Converter_.emplace(dataType, Settings_, logicalType);
    ExpectConversion(column, logicalType, {"#"});
}

TEST_F(TCHToYTConversionTest, TzTupleRejectsPartialNulls)
{
    auto dataType = DB::DataTypeFactory::instance().get("Tuple(Nullable(DateTime64(6)), Nullable(UInt16))");
    auto logicalType = OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp64));
    auto arrayType = std::make_shared<DB::DataTypeArray>(dataType);
    for (const auto& tuple : {
        DB::Tuple{DB::Field(), DB::UInt16(0)},
        DB::Tuple{DB::DecimalField(DB::DateTime64(42), /*scale*/ 6), DB::Field()},
    }) {
        Converter_.emplace(dataType, Settings_, logicalType);
        auto column = MakeColumn(dataType, {tuple});
        EXPECT_THROW_WITH_SUBSTRING(
            Converter_->ConvertColumnToUnversionedValues(column),
            "both tuple elements must be NULL or be present");

        Converter_.emplace(arrayType, Settings_, ListLogicalType(logicalType));
        auto arrayColumn = MakeColumn(arrayType, {DB::Array{tuple}});
        EXPECT_THROW_WITH_SUBSTRING(
            Converter_->ConvertColumnToUnversionedValues(arrayColumn),
            "both tuple elements must be NULL or be present");
    }
}

TEST_F(TCHToYTConversionTest, DateTime64TuplesInArrayWithTzTypeHint)
{
    auto dataType = DB::DataTypeFactory::instance().get("Array(Tuple(DateTime64(6), UInt16))");
    auto logicalType = ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp64));
    const std::string timezone = "Europe/Moscow";
    auto column = MakeColumn(dataType, {
        DB::Array{DB::Tuple{
            DB::DecimalField(DB::DateTime64(42), 6),
            DB::UInt16(NTzTypes::GetTzIndex(timezone)),
        }},
    });
    auto expectedYson = ConvertToYsonString(std::vector{NTzTypes::MakeTzString<i64>(42, timezone)});

    Converter_.emplace(dataType, Settings_, logicalType);
    ExpectYsonConversion(column, logicalType, {expectedYson.AsStringBuf()});
}

TEST_F(TCHToYTConversionTest, TzTupleRejectsIncompatibleShapes)
{
    auto logicalType = SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp64);
    for (const auto* typeName : {
        "Tuple(DateTime64(6))",
        "Tuple(DateTime64(6), UInt16, UInt16)",
        "Tuple(DateTime64(6), UInt32)",
        "Tuple(String, UInt16)",
        "Tuple(Date, UInt16)",
        "Tuple(Date32, UInt16)",
        "Tuple(DateTime, UInt16)",
        "Tuple(Nullable(DateTime64(6)), UInt16)",
        "Tuple(DateTime64(6), Nullable(UInt16))",
    }) {
        SCOPED_TRACE(typeName);
        auto dataType = DB::DataTypeFactory::instance().get(typeName);
        EXPECT_THROW_WITH_SUBSTRING(
            Converter_.emplace(dataType, Settings_, logicalType),
            "is not representable as YT type");
    }
}

TEST_F(TCHToYTConversionTest, TzTupleRejectsMismatchedDateTime64Scale)
{
    for (const auto& [typeName, targetType] : {
        std::pair{"Tuple(DateTime64(3), UInt16)", ESimpleLogicalValueType::TzTimestamp64},
        std::pair{"Tuple(DateTime64(0), UInt16)", ESimpleLogicalValueType::TzTimestamp64},
        std::pair{"Tuple(DateTime64(0), UInt16)", ESimpleLogicalValueType::TzTimestamp},
        std::pair{"Tuple(DateTime64(6), UInt16)", ESimpleLogicalValueType::TzDatetime64},
    }) {
        SCOPED_TRACE(Format("%v -> %lv", typeName, targetType));
        auto dataType = DB::DataTypeFactory::instance().get(typeName);
        EXPECT_THROW_WITH_SUBSTRING(
            Converter_.emplace(dataType, Settings_, SimpleLogicalType(targetType)),
            "is not representable as YT type");
    }
}

TEST_F(TCHToYTConversionTest, NestedDateTimeTypesWithExplicitTimezone)
{
    TDefaultTimezoneGuard timezoneGuard("Asia/Dubai");
    const std::string timezone = "Europe/Moscow";

    auto dataType = DB::DataTypeFactory::instance().get(
        "Map(String, Nullable(DateTime64(6, 'Europe/Moscow')))");
    auto column = MakeColumn(dataType, {
        DB::Map{
            DB::Tuple{DB::String("first"), DB::DecimalField(DB::DateTime64(42), 6)},
            DB::Tuple{DB::String("second"), DB::Field()},
        },
    });

    auto expectedLogicalType = DictLogicalType(
        SimpleLogicalType(ESimpleLogicalValueType::String),
        OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp64)));
    auto firstValueYson = NTzTypes::MakeTzString<i64>(42, timezone);

    TStringStream outputStream;
    ::NYson::TYsonWriter writer(&outputStream, NYson::EYsonFormat::Binary);
    // [[first;<firstValueYson>;];[second;#;];].
    writer.OnBeginList();
        writer.OnListItem();
            writer.OnBeginList();
                writer.OnListItem();
                    writer.OnStringScalar("first");
                writer.OnListItem();
                    writer.OnStringScalar(firstValueYson);
            writer.OnEndList();
        writer.OnListItem();
            writer.OnBeginList();
                writer.OnListItem();
                    writer.OnStringScalar("second");
                writer.OnListItem();
                    writer.OnEntity();
            writer.OnEndList();
    writer.OnEndList();

    Converter_.emplace(dataType, Settings_);
    std::vector<TString> expectedYsons({outputStream.Str()});
    ExpectYsonConversion(column, expectedLogicalType, ToStringBufs(expectedYsons));
}

TEST_F(TCHToYTConversionTest, NestedDateTimeTypesWithLogicalTypeHints)
{
    TDefaultTimezoneGuard timezoneGuard("Europe/Moscow");
    const std::string timezone = "Europe/Moscow";

    auto dataType = DB::DataTypeFactory::instance().get(
        "Tuple(Array(Nullable(DateTime64(0))), Map(String, DateTime64(6)))");
    auto column = MakeColumn(dataType, {
        DB::Tuple{
            DB::Array{DB::DecimalField(DB::DateTime64(-42), 0), DB::Field()},
            DB::Map{DB::Tuple{DB::String("key"), DB::DecimalField(DB::DateTime64(42), 6)}},
        },
    });

    auto hint = TupleLogicalType({
        ListLogicalType(OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::TzDatetime64))),
        DictLogicalType(
            SimpleLogicalType(ESimpleLogicalValueType::String),
            SimpleLogicalType(ESimpleLogicalValueType::TzTimestamp64)),
    });
    auto datetime64ValueYson = NTzTypes::MakeTzString<i64>(-42, timezone);
    auto timestamp64ValueYson = NTzTypes::MakeTzString<i64>(42, timezone);

    TStringStream outputStream;
    ::NYson::TYsonWriter writer(&outputStream, NYson::EYsonFormat::Binary);
    // [[<datetime64ValueYson>;#;];[key;<timestamp64ValueYson>];].
    writer.OnBeginList();
        writer.OnListItem();
            writer.OnBeginList();
                writer.OnListItem();
                    writer.OnStringScalar(datetime64ValueYson);
                writer.OnListItem();
                    writer.OnEntity();
            writer.OnEndList();
        writer.OnListItem();
            writer.OnBeginList();
                writer.OnListItem();
                    writer.OnBeginList();
                        writer.OnListItem();
                            writer.OnStringScalar("key");
                        writer.OnListItem();
                            writer.OnStringScalar(timestamp64ValueYson);
                    writer.OnEndList();
            writer.OnEndList();
    writer.OnEndList();

    Converter_.emplace(dataType, Settings_, hint);
    std::vector<TString> expectedYsons({outputStream.Str()});
    ExpectYsonConversion(column, hint, ToStringBufs(expectedYsons));
}

TEST_F(TCHToYTConversionTest, NestedDateTimeTypesWithoutExplicitTimezone)
{
    auto dataType = DB::DataTypeFactory::instance().get(
        "Array(Tuple(Date, Date32, DateTime, DateTime64(0), DateTime64(6)))");
    auto column = MakeColumn(dataType, {
        DB::Array{
            DB::Tuple{
                DB::UInt16(1),
                DB::Int32(-2),
                DB::UInt32(3),
                DB::DecimalField(DB::DateTime64(-4), 0),
                DB::DecimalField(DB::DateTime64(5), 6),
            },
        },
    });

    auto expectedLogicalType = ListLogicalType(TupleLogicalType({
        SimpleLogicalType(ESimpleLogicalValueType::Date),
        SimpleLogicalType(ESimpleLogicalValueType::Date32),
        SimpleLogicalType(ESimpleLogicalValueType::Datetime),
        SimpleLogicalType(ESimpleLogicalValueType::Datetime64),
        SimpleLogicalType(ESimpleLogicalValueType::Timestamp64),
    }));

    TStringStream outputStream;
    ::NYson::TYsonWriter writer(&outputStream, NYson::EYsonFormat::Binary);
    // [[1u;-2;3;-4;5];].
    writer.OnBeginList();
        writer.OnListItem();
            writer.OnBeginList();
                writer.OnListItem();
                    writer.OnUint64Scalar(1);
                writer.OnListItem();
                    writer.OnInt64Scalar(-2);
                writer.OnListItem();
                    writer.OnUint64Scalar(3);
                writer.OnListItem();
                    writer.OnInt64Scalar(-4);
                writer.OnListItem();
                    writer.OnInt64Scalar(5);
            writer.OnEndList();
    writer.OnEndList();

    Converter_.emplace(dataType, Settings_);
    std::vector<TString> expectedYsons({outputStream.Str()});
    ExpectYsonConversion(column, expectedLogicalType, ToStringBufs(expectedYsons));
}

TEST_F(TCHToYTConversionTest, Decimal)
{
    std::vector<TString> expectedValues = {
        "0",
        "1.23",
        "-1",
        "0.001",
        "123456.123",
        "999999.999",
        "-999999.999",
    };

    for (int precision : {9, 15, 18, 19, 35}) {
        int scale = 3;
        auto dataType = DB::createDecimal<DB::DataTypeDecimal>(precision, scale);

        std::vector<TString> ysonStrings;
        std::vector<DB::Field> fields;

        for (const auto& value : expectedValues) {
            TString binary = TDecimal::TextToBinary(value, precision, scale);
            ysonStrings.emplace_back(ConvertToYsonString(binary).ToString());

            auto addDecimalField = [&]<typename DecimalType>(TString value) {
                auto chValue = std::make_shared<DB::DataTypeDecimal<DecimalType>>(precision, scale)->parseFromString(value);
                fields.emplace_back(DB::DecimalField(chValue, scale));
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

        auto column = MakeColumn(dataType, fields);
        auto expectedLogicalType = DecimalLogicalType(precision, scale);
        auto expectedYsons = ToStringBufs(ysonStrings);

        Converter_.emplace(dataType, Settings_);

        ExpectConversion(column, expectedLogicalType, expectedYsons);
    }
}

TEST_F(TCHToYTConversionTest, NullableDecimal)
{
    std::vector<TString> expectedValues = {
        "0",
        "1.23",
        "#",
        "-1",
        "0.001",
        "123456.123",
        "#",
        "999999.999",
        "-999999.999",
        "#",
    };

    for (int precision : {9, 15, 18, 19, 35}) {
        int scale = 3;
        auto dataType = DB::makeNullable(DB::createDecimal<DB::DataTypeDecimal>(precision, scale));

        std::vector<TString> ysonStrings;
        std::vector<DB::Field> fields;

        for (const auto& value : expectedValues) {
            if (value == "#") {
                ysonStrings.emplace_back(value);
                fields.emplace_back(DB::Null());
            } else {
                TString binary = TDecimal::TextToBinary(value, precision, scale);
                ysonStrings.emplace_back(ConvertToYsonString(binary).ToString());

                if (precision <= 9) {
                    auto parsedValue = TDecimal::ParseBinary32(precision, binary);
                    fields.emplace_back(DB::DecimalField(DB::Decimal32(parsedValue), scale));
                } else if (precision <= 18) {
                    auto parsedValue = TDecimal::ParseBinary64(precision, binary);
                    fields.emplace_back(DB::DecimalField(DB::Decimal64(parsedValue), scale));
                } else {
                    auto ytValue = TDecimal::ParseBinary128(precision, binary);
                    DB::Decimal128 chValue;
                    std::memcpy(&chValue, &ytValue, sizeof(ytValue));
                    fields.emplace_back(DB::DecimalField(chValue, scale));
                }
            }
        }

        auto column = MakeColumn(dataType, fields);
        auto expectedLogicalType = OptionalLogicalType(DecimalLogicalType(precision, scale));
        auto expectedYsons = ToStringBufs(ysonStrings);

        Converter_.emplace(dataType, Settings_);

        ExpectConversion(column, expectedLogicalType, expectedYsons);
    }
}

TEST_F(TCHToYTConversionTest, NullableInt64)
{
    auto dataType = DB::makeNullable(std::make_shared<DB::DataTypeInt64>());

    auto column = MakeColumn(dataType, {
        DB::Int64(42),
        DB::Field(),
        DB::Int64(-11),
        DB::Field(),
        DB::Int64(0),
    });

    std::vector<TStringBuf> expectedValueYsons = {
        "42",
        "#",
        "-11",
        "#",
        "0",
    };

    auto expectedLogicalType = OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64));

    Converter_.emplace(dataType, Settings_);

    ExpectConversion(column, expectedLogicalType, expectedValueYsons);
}

TEST_F(TCHToYTConversionTest, ArrayInt32)
{
    auto dataType = std::make_shared<DB::DataTypeArray>(std::make_shared<DB::DataTypeInt32>());

    auto column = MakeColumn(dataType, {
        DB::Array{DB::Int32(42), DB::Int32(10)},
        DB::Array(),
        DB::Array{DB::Int32(-17)},
    });

    std::vector<TStringBuf> expectedValueYsons = {
        "[42;10]",
        "[]",
        "[-17]",
    };

    auto expectedLogicalType = ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int32));

    Converter_.emplace(dataType, Settings_);

    ExpectYsonConversion(column, expectedLogicalType, expectedValueYsons);
}

TEST_F(TCHToYTConversionTest, EmptyArrayString)
{
    auto dataType = std::make_shared<DB::DataTypeArray>(std::make_shared<DB::DataTypeString>());

    auto column = MakeColumn(dataType, {
        DB::Array{},
        DB::Array(),
        DB::Array{},
    });

    std::vector<TStringBuf> expectedValueYsons = {
        "[]",
        "[]",
        "[]",
    };

    auto expectedLogicalType = ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String));

    Converter_.emplace(dataType, Settings_);

    ExpectYsonConversion(column, expectedLogicalType, expectedValueYsons);
}

TEST_F(TCHToYTConversionTest, ArrayNullableString)
{
    auto dataType = std::make_shared<DB::DataTypeArray>(DB::makeNullable(std::make_shared<DB::DataTypeString>()));

    auto column = MakeColumn(dataType, {
        DB::Array{DB::String("foo"), DB::Field(), DB::String("bar")},
        DB::Array(),
        DB::Array{DB::String("baz")},
        DB::Array{DB::Field(), DB::Field()},
        DB::Array(),
        DB::Array{DB::String("qux")},
    });

    std::vector<TStringBuf> expectedValueYsons = {
        "[foo;#;bar]",
        "[]",
        "[baz]",
        "[#;#]",
        "[]",
        "[qux]",
    };

    auto expectedLogicalType = ListLogicalType(OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String)));

    Converter_.emplace(dataType, Settings_);

    ExpectYsonConversion(column, expectedLogicalType, expectedValueYsons);
}

TEST_F(TCHToYTConversionTest, TupleUInt32StringBoolean)
{
    auto dataType = std::make_shared<DB::DataTypeTuple>(std::vector<DB::DataTypePtr>{
        std::make_shared<DB::DataTypeUInt32>(),
        std::make_shared<DB::DataTypeString>(),
        GetDataTypeBoolean(),
    });

    auto column = MakeColumn(dataType, {
        DB::Tuple{DB::UInt32(42), DB::String("foo"), DB::UInt8(0)},
        DB::Tuple{DB::UInt32(123), DB::String("bar"), DB::UInt8(1)},
    });

    std::vector<TStringBuf> expectedValueYsons = {
        "[42u;foo;%false]",
        "[123u;bar;%true]",
    };

    auto expectedLogicalType = TupleLogicalType({
        SimpleLogicalType(ESimpleLogicalValueType::Uint32),
        SimpleLogicalType(ESimpleLogicalValueType::String),
        SimpleLogicalType(ESimpleLogicalValueType::Boolean),
    });

    Converter_.emplace(dataType, Settings_);

    ExpectYsonConversion(column, expectedLogicalType, expectedValueYsons);
}

TEST_F(TCHToYTConversionTest, NamedTupleInt8Double)
{
    auto dataType = std::make_shared<DB::DataTypeTuple>(std::vector<DB::DataTypePtr>{
        std::make_shared<DB::DataTypeInt8>(),
        std::make_shared<DB::DataTypeFloat64>(),
    }, std::vector<std::string>{
        "my_precious_int8",
        "their_ugly_float64",
    });

    auto column = MakeColumn(dataType, {
        DB::Tuple{DB::Int8(42), DB::Float64(6.25)},
        DB::Tuple{DB::Int8(-17), DB::Float64(-1.25)},
    });

    std::vector<TStringBuf> expectedValueYsons = {
        "[42;6.25]",
        "[-17;-1.25]",
    };

    auto expectedLogicalType = StructLogicalType({
        {"my_precious_int8", "my_precious_int8", SimpleLogicalType(ESimpleLogicalValueType::Int8)},
        {"their_ugly_float64", "their_ugly_float64", SimpleLogicalType(ESimpleLogicalValueType::Double)},
    }, /*removedFieldStableNames*/ {});

    Converter_.emplace(dataType, Settings_);

    ExpectYsonConversion(column, expectedLogicalType, expectedValueYsons);
}

TEST_F(TCHToYTConversionTest, LowCadrinalityString)
{
    auto dataType = std::make_shared<DB::DataTypeLowCardinality>(std::make_shared<DB::DataTypeString>());

    auto column = MakeColumn(dataType, {
        DB::Field("a"),
        DB::Field("abcd"),
        DB::Field("a"),
        DB::Field("b"),
    });

    std::vector<TStringBuf> expectedValueYsons = {
        "a",
        "abcd",
        "a",
        "b",
    };

    auto expectedLogicalType = SimpleLogicalType(ESimpleLogicalValueType::String);

    Converter_.emplace(dataType, Settings_);

    ExpectConversion(column, expectedLogicalType, expectedValueYsons);
}

TEST_F(TCHToYTConversionTest, LowCadrinalityNullable)
{
    auto dataType = std::make_shared<DB::DataTypeLowCardinality>(
            std::make_shared<DB::DataTypeNullable>(
                std::make_shared<DB::DataTypeString>()));

    auto column = MakeColumn(dataType, {
        DB::Field("a"),
        DB::Field("abcd"),
        DB::Field(),
        DB::Field("b"),
    });

    std::vector<TStringBuf> expectedValueYsons = {
        "a",
        "abcd",
        "#",
        "b",
    };

    auto expectedLogicalType = OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String));

    Converter_.emplace(dataType, Settings_);

    ExpectConversion(column, expectedLogicalType, expectedValueYsons);
}

TEST_F(TCHToYTConversionTest, MapInt32String)
{
    auto dataType = std::make_shared<DB::DataTypeMap>(
        std::make_shared<DB::DataTypeInt32>(),
        std::make_shared<DB::DataTypeString>()
    );

    auto column = MakeColumn(dataType, {
        DB::Map{DB::Tuple{DB::Int32(42), DB::String("foo")}, DB::Tuple{DB::Int32(27), DB::String("bar")}},
        DB::Map{},
        DB::Map{DB::Tuple{DB::Int32(-1), DB::String("")}},
    });

    std::vector<TStringBuf> expectedValueYsons = {
        "[[42; foo]; [27; bar]]",
        "[]",
        "[[-1; \"\"]]",
    };

    auto expectedLogicalType = DictLogicalType(
        SimpleLogicalType(ESimpleLogicalValueType::Int32),
        SimpleLogicalType(ESimpleLogicalValueType::String)
    );

    Converter_.emplace(dataType, Settings_);

    ExpectYsonConversion(column, expectedLogicalType, expectedValueYsons);
}

TEST_F(TCHToYTConversionTest, LowCadrinalityComposite)
{
    auto dataType = std::make_shared<DB::DataTypeArray>(
            std::make_shared<DB::DataTypeLowCardinality>(
                std::make_shared<DB::DataTypeString>()));

    auto column = MakeColumn(dataType, {
        DB::Array{DB::Field("a"), DB::Field("b")},
        DB::Array{DB::Field("abcd")},
    });

    std::vector<TStringBuf> expectedValueYsons = {
        "[a;b]",
        "[abcd]",
    };

    auto expectedLogicalType = ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String));

    Converter_.emplace(dataType, Settings_);

    ExpectYsonConversion(column, expectedLogicalType, expectedValueYsons);
}

TEST_F(TCHToYTConversionTest, UnsupportedTypesToString)
{
    auto dataTypeUUID = std::make_shared<DB::DataTypeUUID>();
    auto columnUUID = MakeColumn(dataTypeUUID, {
        DB::UUID(123454321),
    });

    std::vector<TStringBuf> expectedUUIDValueYsons = {
        R"("00000000-075b-c371-0000-000000000000")",
    };

    auto expectedUUIDLogicalType = SimpleLogicalType(ESimpleLogicalValueType::String);

    EXPECT_THROW(Converter_.emplace(dataTypeUUID, Settings_), std::exception);

    auto dataTypeArrayUUID = std::make_shared<DB::DataTypeArray>(dataTypeUUID);

    auto columnArrayUUID = MakeColumn(dataTypeArrayUUID, {
        DB::Array{
            DB::UUID{},
            DB::UUID{123454321},
        },
    });

    std::vector<TStringBuf> expectedArrayUUIDValueYsons = {
        R"(["00000000-0000-0000-0000-000000000000";"00000000-075b-c371-0000-000000000000";])",
    };

    auto expectedArrayUUIDLogicalType = ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::String));

    EXPECT_THROW(Converter_.emplace(dataTypeArrayUUID, Settings_), std::exception);

    auto compositeSettings = New<TCompositeSettings>();
    compositeSettings->ConvertUnsupportedTypesToString = true;
    auto settings = New<TConversionSettings>();
    settings->Composite = compositeSettings;

    Converter_.emplace(dataTypeUUID, settings);
    ExpectConversion(columnUUID, expectedUUIDLogicalType, expectedUUIDValueYsons);

    Converter_.emplace(dataTypeArrayUUID, settings);
    ExpectYsonConversion(columnArrayUUID, expectedArrayUUIDLogicalType, expectedArrayUUIDValueYsons);

    settings->Composite->AnnotateResultSchemaWithNativeTypes = true;
    auto expectedTaggedUUIDLogicalType = TaggedLogicalType("UUID", expectedUUIDLogicalType);
    auto expectedTaggedArrayUUIDLogicalType = TaggedLogicalType(
        "Array",
        ListLogicalType(TaggedLogicalType("UUID", expectedUUIDLogicalType)));

    Converter_.emplace(dataTypeUUID, settings);
    ExpectConversion(columnUUID, expectedTaggedUUIDLogicalType, expectedUUIDValueYsons);

    Converter_.emplace(dataTypeArrayUUID, settings);
    ExpectYsonConversion(columnArrayUUID, expectedTaggedArrayUUIDLogicalType, expectedArrayUUIDValueYsons);
}


////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NClickHouseServer
