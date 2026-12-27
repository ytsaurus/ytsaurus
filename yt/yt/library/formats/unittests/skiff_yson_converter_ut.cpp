#include <yt/yt/library/logical_type_shortcuts/logical_type_shortcuts.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/library/formats/skiff_yson_converter.h>

#include <yt/yt/core/yson/parser.h>
#include <yt/yt/core/yson/pull_parser.h>
#include <yt/yt/core/yson/token_writer.h>
#include <yt/yt/core/yson/writer.h>

#include <library/cpp/skiff/skiff.h>
#include <library/cpp/skiff/skiff_schema.h>

#include <library/cpp/yt/coding/varint.h>

#include <library/cpp/yt/string/stream.h>
#include <library/cpp/yt/string/string.h>

#include <util/string/cast.h>
#include <util/string/hex.h>

#include <util/stream/mem.h>

#include <cmath>
#include <limits>

namespace NYT::NFormats {
namespace {

////////////////////////////////////////////////////////////////////////////////

using namespace NTableClient;
using namespace NSkiff;
using namespace NYson;
using namespace NTableClient::NLogicalTypeShortcuts;

////////////////////////////////////////////////////////////////////////////////

std::shared_ptr<TSkiffSchema> SkiffOptional(std::shared_ptr<TSkiffSchema> skiffSchema)
{
    return CreateVariant8Schema({
        CreateSimpleTypeSchema(EWireType::Nothing),
        std::move(skiffSchema)
    });
}

std::string ConvertYsonHex(
    const TLogicalTypePtr& logicalType,
    const std::shared_ptr<TSkiffSchema>& skiffSchema,
    TStringBuf ysonString,
    const TYsonToSkiffConverterConfig& config = {})
{
    auto converter = CreateYsonToSkiffConverter(
        TComplexTypeFieldDescriptor("test-field", logicalType),
        skiffSchema,
        config);

    // Yson parsers have a bug when they can't parse some values that end unexpectedly.
    std::string spacedYsonInput = std::string{ysonString} + " ";

    TStdStringStream out;
    {
        TCheckedInDebugSkiffWriter writer(skiffSchema, &out);

        TMemoryInput in(spacedYsonInput);
        TYsonPullParser pullParser(&in, EYsonType::Node);
        TYsonPullParserCursor cursor(&pullParser);

        converter(&cursor, &writer);

        EXPECT_EQ(cursor.GetCurrent().GetType(), EYsonItemType::EndOfStream);
        writer.Finish();
    }

    return AsciiStringToLower(HexEncode(out.Str()));
}

std::string ConvertHexToTextYson(
    const TLogicalTypePtr& logicalType,
    const std::shared_ptr<TSkiffSchema>& skiffSchema,
    TStringBuf hexString,
    const TSkiffToYsonConverterConfig& config = {})
{
    auto converter = CreateSkiffToYsonConverter(TComplexTypeFieldDescriptor("test-field", logicalType), skiffSchema, config);

    TStdStringStream binaryOut;
    {
        std::string binaryString = HexDecode(hexString);
        TMemoryInput in(binaryString);
        TCheckedInDebugSkiffParser parser(skiffSchema, &in);

        auto writer = TCheckedInDebugYsonTokenWriter(&binaryOut);
        converter(&parser, &writer);
        EXPECT_EQ(parser.GetReadBytesCount(), binaryString.size());
    }
    binaryOut.Finish();

    TStdStringStream out;
    {
        auto writer = TBufferedYsonWriter(&out, EYsonFormat::Text);
        ParseYsonStringBuffer(binaryOut.Str(), EYsonType::Node, &writer);
        writer.Flush();
    }
    out.Finish();

    return out.Str();
}


#define CHECK_BIDIRECTIONAL_CONVERSION(logicalType, skiffSchema, ysonString, skiffString, ...) \
    do { \
        std::tuple<TYsonToSkiffConverterConfig, TSkiffToYsonConverterConfig> cfg = {__VA_ARGS__}; \
        auto actualSkiffString = ConvertYsonHex(logicalType, skiffSchema, ysonString, std::get<0>(cfg)); \
        EXPECT_EQ(actualSkiffString, skiffString) << "Yson -> Skiff conversion error"; \
        auto actualYsonString = ConvertHexToTextYson(logicalType, skiffSchema, skiffString, std::get<1>(cfg)); \
        EXPECT_EQ(actualYsonString, ysonString) << "Skiff -> Yson conversion error"; \
    } while (0)


TEST(TYsonSkiffConverterTest, SimpleTypes)
{
    CHECK_BIDIRECTIONAL_CONVERSION(
        Int8(),
        CreateSimpleTypeSchema(EWireType::Int64),
        "-42",
        "d6ffffff" "ffffffff");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Uint64(),
        CreateSimpleTypeSchema(EWireType::Uint64),
        "42u",
        "2a000000" "00000000");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Uint64(),
        CreateSimpleTypeSchema(EWireType::Uint64),
        "8u",
        "08000000" "00000000");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Bool(),
        CreateSimpleTypeSchema(EWireType::Boolean),
        "%true",
        "01");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Double(),
        CreateSimpleTypeSchema(EWireType::Double),
        "0.",
        "00000000" "00000000");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Float(),
        CreateSimpleTypeSchema(EWireType::Double),
        "0.",
        "00000000" "00000000");

    CHECK_BIDIRECTIONAL_CONVERSION(
        String(),
        CreateSimpleTypeSchema(EWireType::String32),
        "\"foo\"",
        "03000000" "666f6f");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Int32(),
        CreateSimpleTypeSchema(EWireType::VarInt32),
        "-42",
        "53");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Int64(),
        CreateSimpleTypeSchema(EWireType::VarInt64),
        "-42",
        "53");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Float(),
        CreateSimpleTypeSchema(EWireType::Float),
        "0.",
        "00000000");

    CHECK_BIDIRECTIONAL_CONVERSION(
        String(),
        CreateSimpleTypeSchema(EWireType::StringVar),
        "\"foo\"",
        "06" "666f6f");

    CHECK_BIDIRECTIONAL_CONVERSION(
        String(),
        CreateStringFixedSchema(3),
        "\"foo\"",
        "666f6f");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Null(),
        CreateSimpleTypeSchema(EWireType::Nothing),
        "#",
        "");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Uuid(),
        CreateSimpleTypeSchema(EWireType::Uint128),
        "\"\\xF0\\xF1\\xF2\\xF3\\xF4\\xF5\\xF6\\xF7\\xF8\\xF9\\xFA\\xFB\\xFC\\xFD\\xFE\\xFF\"",
        "fffefdfcfbfaf9f8f7f6f5f4f3f2f1f0");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Uuid(),
        CreateSimpleTypeSchema(EWireType::String32),
        "\"\\xF0\\xF1\\xF2\\xF3\\xF4\\xF5\\xF6\\xF7\\xF8\\xF9\\xFA\\xFB\\xFC\\xFD\\xFE\\xFF\"",
        "10000000f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Yson(),
        CreateSimpleTypeSchema(EWireType::Int64),
        "-42",
        "d6ffffff" "ffffffff");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Date32(),
        CreateSimpleTypeSchema(EWireType::Int8),
        "-42",
        "d6");

    EXPECT_THROW_WITH_SUBSTRING(
        ConvertYsonHex(Date32(), CreateSimpleTypeSchema(EWireType::String32), "-42"),
        "Unexpected wire type: expected one of \"int8\", \"int16\", \"int32\", \"int64\", "
        "\"var_int32\", \"var_int64\", \"yson32\", got \"string32\"");
    EXPECT_THROW_WITH_SUBSTRING(
        ConvertHexToTextYson(Date32(), CreateSimpleTypeSchema(EWireType::String32), "00000000"),
        "Unexpected wire type: expected one of \"int8\", \"int16\", \"int32\", \"int64\", "
        "\"var_int32\", \"var_int64\", \"yson32\", got \"string32\"");
}

TEST(TYsonSkiffConverterTest, RejectsWrongLengthTzDatetimePayloads)
{
    const auto logicalType = TzDatetime();
    const auto schema = CreateTupleSchema({
        CreateSimpleTypeSchema(EWireType::Uint32),
        CreateSimpleTypeSchema(EWireType::Uint16),
    });

    EXPECT_THROW_WITH_SUBSTRING(
        ConvertYsonHex(logicalType, schema, R"("abcde")"),
        "Invalid length of TzType<unsigned int>: 5");
    EXPECT_THROW_WITH_SUBSTRING(
        ConvertYsonHex(logicalType, schema, R"("abcdefg")"),
        "Invalid length of TzType<unsigned int>: 7");

    for (auto hex : {"000000", "00000000", "0000000001"}) {
        SCOPED_TRACE(hex);
        EXPECT_THROW_WITH_SUBSTRING(
            ConvertHexToTextYson(logicalType, schema, hex),
            "Premature end of stream while parsing Skiff");
    }
}

TEST(TYsonSkiffConverterTest, RejectsInvalidTzTupleChildren)
{
    const TComplexTypeFieldDescriptor field("datetime", TzDatetime());
    const auto timeValueSchema = CreateSimpleTypeSchema(EWireType::Uint32);
    const auto tzIdSchema = CreateSimpleTypeSchema(EWireType::Uint16);
    const auto signedTzIdSchema = CreateSimpleTypeSchema(EWireType::Int16);

    EXPECT_THROW_WITH_SUBSTRING(
        CreateYsonToSkiffConverter(field, CreateTupleSchema({timeValueSchema})),
        R"(Wire type "tuple" must have two children, got 1)");
    EXPECT_THROW_WITH_SUBSTRING(
        CreateYsonToSkiffConverter(field, CreateTupleSchema({timeValueSchema, tzIdSchema, tzIdSchema})),
        R"(Wire type "tuple" must have two children, got 3)");
    EXPECT_THROW_WITH_SUBSTRING(
        CreateYsonToSkiffConverter(field, CreateTupleSchema({timeValueSchema, signedTzIdSchema})),
        R"(Second child must have wire type "uint16", got "int16")");
}

TEST(TYsonSkiffConverterTest, DoubleRejectsFloatWireType)
{
    const auto floatSchema = CreateSimpleTypeSchema(EWireType::Float);
    const auto expectedError = R"(Unexpected wire type: expected one of "double", "yson32", got "float")";
    EXPECT_THROW_WITH_SUBSTRING(ConvertYsonHex(Double(), floatSchema, "1."), expectedError);
    EXPECT_THROW_WITH_SUBSTRING(ConvertHexToTextYson(Double(), floatSchema, "0000803f"), expectedError);

    const auto listSchema = CreateRepeatedVariant8Schema({floatSchema});
    EXPECT_THROW_WITH_SUBSTRING(ConvertYsonHex(List(Double()), listSchema, "[]"), expectedError);
    EXPECT_THROW_WITH_SUBSTRING(ConvertHexToTextYson(List(Double()), listSchema, "ff"), expectedError);
}

TEST(TYsonSkiffConverterTest, FloatWireTypeRejectsFiniteOverflow)
{
    const auto logicalType = Optional(Yson());
    const auto schema = SkiffOptional(CreateSimpleTypeSchema(EWireType::Float));
    constexpr double maxFiniteFloat = std::numeric_limits<float>::max();
    const double nextDoubleAboveMaxFloat = std::nextafter(maxFiniteFloat, std::numeric_limits<double>::infinity());

    EXPECT_EQ(ConvertYsonHex(logicalType, schema, FloatToString(maxFiniteFloat)), "01" "ffff7f7f");
    EXPECT_EQ(ConvertYsonHex(logicalType, schema, FloatToString(-maxFiniteFloat)), "01" "ffff7fff");
    EXPECT_THROW_WITH_SUBSTRING(
        ConvertYsonHex(logicalType, schema, FloatToString(nextDoubleAboveMaxFloat)),
        R"(Value 3.402823466385289e+38 is out of range of wire type "float")");
    EXPECT_THROW_WITH_SUBSTRING(
        ConvertYsonHex(logicalType, schema, FloatToString(-nextDoubleAboveMaxFloat)),
        R"(Value -3.402823466385289e+38 is out of range of wire type "float")");
}

TEST(TYsonSkiffConverterTest, NonFiniteValuesRoundTripAsFloat)
{
    const auto logicalType = Optional(Yson());
    const auto schema = SkiffOptional(CreateSimpleTypeSchema(EWireType::Float));
    for (const auto* value : {"%nan", "%inf", "%-inf"}) {
        EXPECT_EQ(ConvertHexToTextYson(logicalType, schema, ConvertYsonHex(logicalType, schema, value)), value);
    }
}

TEST(TYsonSkiffConverterTest, Yson32)
{
    CHECK_BIDIRECTIONAL_CONVERSION(
        Yson(),
        CreateSimpleTypeSchema(EWireType::Yson32),
        "-42",
        "02000000" "0253");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Yson(),
        CreateSimpleTypeSchema(EWireType::Yson32),
        "#",
        "01000000" "23");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Yson(),
        CreateSimpleTypeSchema(EWireType::Yson32),
        "[1;2;[3;];]",
        "0e000000" "5b02023b02043b5b02063b5d3b5d");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Int64(),
        CreateSimpleTypeSchema(EWireType::Yson32),
        "-42",
        "02000000" "0253");
}

TEST(TYsonSkiffConverterTest, OptionalTypes)
{
    CHECK_BIDIRECTIONAL_CONVERSION(
        Optional(Int64()),
        SkiffOptional(CreateSimpleTypeSchema(EWireType::Int64)),
        "-42",
        "01" "d6ffffff" "ffffffff");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Optional(Int64()),
        SkiffOptional(CreateSimpleTypeSchema(EWireType::Int64)),
        "#",
        "00");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Optional(Optional(Bool())),
        SkiffOptional(SkiffOptional(CreateSimpleTypeSchema(EWireType::Boolean))),
        "[%true;]",
        "01" "01" "01");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Optional(Optional(Bool())),
        SkiffOptional(SkiffOptional(CreateSimpleTypeSchema(EWireType::Boolean))),
        "[#;]",
        "01" "00");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Optional(Optional(Bool())),
        SkiffOptional(SkiffOptional(CreateSimpleTypeSchema(EWireType::Boolean))),
        "#",
        "00");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Optional(List(Bool())),
        SkiffOptional(CreateRepeatedVariant8Schema({CreateSimpleTypeSchema(EWireType::Boolean)})),
        "#",
        "00");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Optional(Optional(List(Bool()))),
        SkiffOptional(
            SkiffOptional(
                CreateRepeatedVariant8Schema({
                    CreateSimpleTypeSchema(EWireType::Boolean)
                }))),
        "[[%true;%false;%true;];]",
        "01" "01" "0001" "0000" "0001" "ff");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Optional(Optional(List(Bool()))),
        SkiffOptional(
            SkiffOptional(
                CreateRepeatedVariant8Schema({
                    CreateSimpleTypeSchema(EWireType::Boolean)
                }))),
        "[#;]",
        "0100");

    EXPECT_THROW_WITH_SUBSTRING(
        ConvertYsonHex(
            Optional(Optional(Bool())),
            SkiffOptional(CreateSimpleTypeSchema(EWireType::Boolean)),
            " [ %true ] "),
        "Optional nesting mismatch");

    EXPECT_THROW_WITH_SUBSTRING(
        ConvertHexToTextYson(
            Optional(Bool()),
            CreateSimpleTypeSchema(EWireType::Boolean),
            "00"),
        "Optional nesting mismatch");

    TYsonToSkiffConverterConfig ysonToSkiffConfig;
    ysonToSkiffConfig.AllowOmitTopLevelOptional = true;

    TSkiffToYsonConverterConfig skiffToYsonConfig;
    skiffToYsonConfig.AllowOmitTopLevelOptional = true;

    CHECK_BIDIRECTIONAL_CONVERSION(
        Optional(Optional(Bool())),
        SkiffOptional(CreateSimpleTypeSchema(EWireType::Boolean)),
        "[%true;]",
        "01" "01",
        ysonToSkiffConfig,
        skiffToYsonConfig);

    CHECK_BIDIRECTIONAL_CONVERSION(
        Optional(Optional(Bool())),
        SkiffOptional(CreateSimpleTypeSchema(EWireType::Boolean)),
        "[#;]",
        "00",
        ysonToSkiffConfig,
        skiffToYsonConfig);

    EXPECT_THROW_WITH_SUBSTRING(
        ConvertYsonHex(
            Optional(Optional(Bool())),
            SkiffOptional(CreateSimpleTypeSchema(EWireType::Boolean)),
            " # ",
            ysonToSkiffConfig),
        "value expected to be nonempty");
}

TEST(TYsonSkiffConverterTest, ListTypesAsRepeatedVariant8)
{
    CHECK_BIDIRECTIONAL_CONVERSION(
        List(Bool()),
        CreateRepeatedVariant8Schema({CreateSimpleTypeSchema(EWireType::Boolean)}),
        "[]",
        "ff");

    CHECK_BIDIRECTIONAL_CONVERSION(
        List(Bool()),
        CreateRepeatedVariant8Schema({CreateSimpleTypeSchema(EWireType::Boolean)}),
        "[%true;%true;%true;]",
        "00" "01" "00" "01" "00" "01" "ff");

    CHECK_BIDIRECTIONAL_CONVERSION(
        List(List(Bool())),
        CreateRepeatedVariant8Schema({CreateRepeatedVariant8Schema({CreateSimpleTypeSchema(EWireType::Boolean)})}),
        "[[];[%true;];[%true;%true;];]",
        "00" "ff" "00" "0001ff" "00" "00010001ff" "ff");
}

TEST(TYsonSkiffConverterTest, ListTypesAsRepeatedBlockVar)
{
    CHECK_BIDIRECTIONAL_CONVERSION(
        List(Bool()),
        CreateRepeatedBlockVarSchema({CreateSimpleTypeSchema(EWireType::Boolean)}),
        "[]",
        "00");

    CHECK_BIDIRECTIONAL_CONVERSION(
        List(Bool()),
        CreateRepeatedBlockVarSchema({CreateSimpleTypeSchema(EWireType::Boolean)}),
        "[%true;%true;%true;]",
        "02" "01" "02" "01" "02" "01" "00");

    CHECK_BIDIRECTIONAL_CONVERSION(
        List(List(Bool())),
        CreateRepeatedBlockVarSchema({CreateRepeatedBlockVarSchema({CreateSimpleTypeSchema(EWireType::Boolean)})}),
        "[[];[%true;];[%true;%true;];]",
        "02" "00" "02" "020100" "02" "0201020100" "00");
}

TEST(TYsonSkiffConverterTest, ListTypesAsMixedWireTypes)
{
    CHECK_BIDIRECTIONAL_CONVERSION(
        List(List(Bool())),
        CreateRepeatedVariant8Schema({CreateRepeatedBlockVarSchema({CreateSimpleTypeSchema(EWireType::Boolean)})}),
        "[[];[%true;];[%true;%true;];]",
        "00" "00" "00" "020100" "00" "0201020100" "ff");

    CHECK_BIDIRECTIONAL_CONVERSION(
        List(List(Bool())),
        CreateRepeatedBlockVarSchema({CreateRepeatedVariant8Schema({CreateSimpleTypeSchema(EWireType::Boolean)})}),
        "[[];[%true;];[%true;%true;];]",
        "02" "ff" "02" "0001ff" "02" "00010001ff" "00");
}

TEST(TYsonSkiffConverterTest, Struct)
{
    CHECK_BIDIRECTIONAL_CONVERSION(
        Struct(
            "key", String(),
            "value", Bool()),
        CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::String32)->SetName("key"),
            CreateSimpleTypeSchema(EWireType::Boolean)->SetName("value"),
        }),
        "[\"true\";%true;]",
        "04000000" "74727565" "01");
}

TEST(TYsonSkiffConverterTest, SkippedFields)
{
    std::string skiffString;
    skiffString = ConvertYsonHex(
        Struct(
            "key", String(),
            "subkey", Int64(),
            "value", Bool()),
        CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::String32)->SetName("key"),
            CreateSimpleTypeSchema(EWireType::Boolean)->SetName("value"),
        }),
        " [ true ; 1; %true ] ");
    EXPECT_EQ(skiffString, "04000000" "74727565" "01"sv);

    skiffString = ConvertYsonHex(
        Struct(
            "key", String(),
            "subkey", Int64(),
            "value", Bool()),
        CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::Int64)->SetName("subkey"),
        }),
        " [ true ; 1; %true ] ");
    EXPECT_EQ(skiffString, "01000000" "00000000"sv);

    try {
        ConvertHexToTextYson(
            Struct(
                "key", String(),
                "subkey", Int64(),
                "value", Bool()),
            CreateTupleSchema({
                CreateSimpleTypeSchema(EWireType::Int64)->SetName("subkey"),
            }),
            "01000000" "00000000");
    } catch (const std::exception& e) {
        EXPECT_THAT(e.what(), testing::ContainsRegex("Non optional struct field .* is missing"));
    }

    CHECK_BIDIRECTIONAL_CONVERSION(
        Struct(
            "key", Optional(String()),
            "subkey", Int64(),
            "value", Optional(Bool())),
        CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::Int64)->SetName("subkey"),
        }),
        "[#;15;#;]",
        "0f000000" "00000000");
}

TEST(TYsonSkiffConverterTest, UnknownSkiffFields)
{
    std::string skiffString;
    skiffString = ConvertYsonHex(
        Struct(
            "key", String(),
            "subkey", Int64(),
            "value", Bool()),
        CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::String32)->SetName("key"),
            SkiffOptional(CreateSimpleTypeSchema(EWireType::String32))->SetName("key2"),
            CreateSimpleTypeSchema(EWireType::Boolean)->SetName("value"),
        }),
        " [ true ; 1; %true ] ");
    EXPECT_EQ(skiffString, "04000000" "74727565" "00" "01"sv);

    skiffString = ConvertYsonHex(
        Struct(
            "key", String(),
            "subkey", Int64(),
            "value", Bool()),
        CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::String32)->SetName("key"),
            CreateSimpleTypeSchema(EWireType::Boolean)->SetName("value"),
            SkiffOptional(CreateSimpleTypeSchema(EWireType::Yson32))->SetName("value2"),
        }),
        " [ true ; 1; %true ] ");
    EXPECT_EQ(skiffString, "04000000" "74727565" "01" "00"sv);


    try {
        ConvertYsonHex(
            Struct(
                "key", String(),
                "subkey", Int64(),
                "value", Bool()),
            CreateTupleSchema({
                CreateSimpleTypeSchema(EWireType::String32)->SetName("key"),
                CreateSimpleTypeSchema(EWireType::Boolean)->SetName("value"),
                CreateSimpleTypeSchema(EWireType::Yson32)->SetName("value2"),
            }),
            " [ true ; 1; %true ] ");
        GTEST_FAIL() << "exception expected";
    } catch (const std::exception& e) {
        EXPECT_THAT(e.what(), testing::ContainsRegex("Non optional Skiff field .* is missing corresponding logical struct field"));
    }

    try {
        ConvertHexToTextYson(
            Struct(
                "key", String(),
                "subkey", Int64(),
                "value", Bool()),
            CreateTupleSchema({
                CreateSimpleTypeSchema(EWireType::String32)->SetName("key"),
                SkiffOptional(CreateSimpleTypeSchema(EWireType::String32))->SetName("key2"),
                CreateSimpleTypeSchema(EWireType::Boolean)->SetName("value"),
            }),
            "04000000" "74727565" "00" "01"sv);
        GTEST_FAIL() << "expected_exception";
    } catch (const std::exception& e) {
        EXPECT_THAT(e.what(), testing::ContainsRegex("is not found in logical type"));
    }
}

TEST(TYsonSkiffConverterTest, Tuple)
{
    CHECK_BIDIRECTIONAL_CONVERSION(
        Tuple(String(), Bool()),
        CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::String32),
            CreateSimpleTypeSchema(EWireType::Boolean),
        }),
        "[\"true\";%true;]",
        "04000000" "74727565" "01");

    CHECK_BIDIRECTIONAL_CONVERSION(
        Tuple(Int64(), Optional(Int64())),
        CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::Int64),
            SkiffOptional(CreateSimpleTypeSchema(EWireType::Int64)),
        }),
        "[2;42;]",
        "02000000" "00000000" "01" "2a000000" "00000000");
}

TEST(TYsonSkiffConverterTest, TupleSkippedFields)
{
    std::string skiffString;
    skiffString = ConvertYsonHex(
        Tuple(String(), Int64(), Bool()),
        CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::String32),
            CreateSimpleTypeSchema(EWireType::Nothing),
            CreateSimpleTypeSchema(EWireType::Boolean),
        }),
        " [ true ; 1; %true ] ");
    EXPECT_EQ(skiffString, "04000000" "74727565" "01"sv);

    skiffString = ConvertYsonHex(
        Tuple(String(), Int64(), Bool()),
        CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::Nothing),
            CreateSimpleTypeSchema(EWireType::Int64),
            CreateSimpleTypeSchema(EWireType::Nothing),
        }),
        " [ true ; 1; %true ] ");
    EXPECT_EQ(skiffString, "01000000" "00000000"sv);

    skiffString = ConvertYsonHex(
        Tuple(Optional(String()), Int64(), Optional(Bool())),
        CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::Nothing),
            CreateSimpleTypeSchema(EWireType::Int64),
            CreateSimpleTypeSchema(EWireType::Nothing)
        }),
        "[#;15;#;]");
    EXPECT_EQ(skiffString, "0f000000" "00000000"sv);
}

TEST(TYsonSkiffConverterTest, DictAsRepeatedVariant8)
{
    CHECK_BIDIRECTIONAL_CONVERSION(
        Dict(String(), Int64()),
        CreateRepeatedVariant8Schema({
            CreateTupleSchema({
                CreateSimpleTypeSchema(EWireType::String32),
                CreateSimpleTypeSchema(EWireType::Int64),
            }),
        }),
        "[[\"one\";1;];[\"two\";2;];]",
        "00" "03000000" "6f6e65" "01000000" "00000000"
        "00" "03000000" "74776f" "02000000" "00000000"
        "ff");
}

TEST(TYsonSkiffConverterTest, DictAsRepeatedBlockVar)
{
    CHECK_BIDIRECTIONAL_CONVERSION(
        Dict(String(), Int64()),
        CreateRepeatedBlockVarSchema({
            CreateTupleSchema({
                CreateSimpleTypeSchema(EWireType::String32),
                CreateSimpleTypeSchema(EWireType::Int64),
            }),
        }),
        "[[\"one\";1;];[\"two\";2;];]",
        "02" "03000000" "6f6e65" "01000000" "00000000"
        "02" "03000000" "74776f" "02000000" "00000000"
        "00");
}

TEST(TYsonSkiffConverterTest, RepeatedBlockVarMultiItemBlocks)
{
    // The writer emits one-item blocks only, so these inputs cannot round-trip.
    const auto listSkiffSchema = CreateRepeatedBlockVarSchema({CreateSimpleTypeSchema(EWireType::Boolean)});
    EXPECT_EQ(
        ConvertHexToTextYson(List(Bool()), listSkiffSchema, "04" "01" "00" "02" "01" "00"),
        "[%true;%false;%true;]");

    // Count -3, then byte size 3.
    EXPECT_EQ(
        ConvertHexToTextYson(List(Bool()), listSkiffSchema, "05" "06" "01" "01" "01" "00"),
        "[%true;%true;%true;]");

    const auto dictSkiffSchema = CreateRepeatedBlockVarSchema({
        CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::String32),
            CreateSimpleTypeSchema(EWireType::Int64),
        }),
    });
    EXPECT_EQ(
        ConvertHexToTextYson(
            Dict(String(), Int64()),
            dictSkiffSchema,
            "04"
            "03000000" "6f6e65" "01000000" "00000000"
            "03000000" "74776f" "02000000" "00000000"
            "00"),
        "[[\"one\";1;];[\"two\";2;];]");
}

TEST(TYsonSkiffConverterTest, MalformedDict)
{
    const auto logicalType = Dict(String(), Int64());
    const auto skiffSchema = CreateRepeatedVariant8Schema({
        CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::String32),
            CreateSimpleTypeSchema(EWireType::Int64)
        })
    });

    EXPECT_THROW_WITH_SUBSTRING(
        ConvertHexToTextYson(logicalType, skiffSchema, "01" "01000000" "6f" "01000000" "00000000" "ff"),
        "Unexpected tag of wire type \"repeated_variant8\"");

    EXPECT_THROW_WITH_SUBSTRING(
        ConvertHexToTextYson(logicalType, skiffSchema, "00" "01000000" "6f" "01000000" "00000000"),
        "Premature end of stream");

    EXPECT_THROW_WITH_SUBSTRING(
        ConvertYsonHex(logicalType, skiffSchema, "[1;]"),
        "expected \"begin_list\" actual: \"int64_value\"");

    EXPECT_THROW_WITH_SUBSTRING(
        ConvertYsonHex(logicalType, skiffSchema, "[[\"one\";1;2;];]"),
        "expected \"end_list\" actual: \"int64_value\"");

    EXPECT_THROW_WITH_SUBSTRING(
        ConvertYsonHex(
            logicalType,
            CreateRepeatedVariant8Schema({CreateSimpleTypeSchema(EWireType::String32)}),
            "[]"),
        "Unexpected wire type: expected \"tuple\", got \"string32\"");

    EXPECT_THROW_WITH_SUBSTRING(
        ConvertYsonHex(
            logicalType,
            CreateRepeatedVariant8Schema({
                CreateTupleSchema({
                    CreateSimpleTypeSchema(EWireType::String32),
                    CreateSimpleTypeSchema(EWireType::Int64),
                    CreateSimpleTypeSchema(EWireType::Int64),
                }),
            }),
            "[]"),
        "Wire type \"tuple\" has unexpected child count: expected 2, got 3");
}

TEST(TYsonSkiffConverterTest, Tagged)
{
    const auto logicalType = Tagged(
        "tag",
        Dict(Tagged("tag", String()), Int64()));
    const auto skiffSchema = CreateRepeatedVariant8Schema({
        CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::String32),
            CreateSimpleTypeSchema(EWireType::Int64)
        })
    });
    CHECK_BIDIRECTIONAL_CONVERSION(
        logicalType,
        skiffSchema,
        "[[\"one\";1;];[\"two\";2;];]",
        "00" "03000000" "6f6e65" "01000000" "00000000"
        "00" "03000000" "74776f" "02000000" "00000000"
        "ff");
}

TEST(TYsonSkiffConverterTest, OptionalVariantSimilarity)
{
    auto logicalType = Optional(
        VariantTuple(Null(), Int64()));

    CHECK_BIDIRECTIONAL_CONVERSION(
        logicalType,
        SkiffOptional(SkiffOptional(CreateSimpleTypeSchema(EWireType::Int64))),
        "[1;42;]",
        "01" "01" "2a000000" "00000000");

    CHECK_BIDIRECTIONAL_CONVERSION(
        logicalType,
        SkiffOptional(SkiffOptional(CreateSimpleTypeSchema(EWireType::Int64))),
        "[0;#;]",
        "01" "00");

    CHECK_BIDIRECTIONAL_CONVERSION(
        logicalType,
        SkiffOptional(SkiffOptional(CreateSimpleTypeSchema(EWireType::Int64))),
        "#",
        "00");

    TYsonToSkiffConverterConfig ysonToSkiffConfig;
    ysonToSkiffConfig.AllowOmitTopLevelOptional = true;

    TSkiffToYsonConverterConfig skiffToYsonConfig;
    skiffToYsonConfig.AllowOmitTopLevelOptional = true;

    CHECK_BIDIRECTIONAL_CONVERSION(
        logicalType,
        SkiffOptional(CreateSimpleTypeSchema(EWireType::Int64)),
        "[1;42;]",
        "01" "2a000000" "00000000",
        ysonToSkiffConfig,
        skiffToYsonConfig);

    CHECK_BIDIRECTIONAL_CONVERSION(
        logicalType,
        SkiffOptional(CreateSimpleTypeSchema(EWireType::Int64)),
        "[0;#;]",
        "00",
        ysonToSkiffConfig,
        skiffToYsonConfig);

    EXPECT_THROW_WITH_SUBSTRING(
        ConvertYsonHex(
            logicalType,
            SkiffOptional(CreateSimpleTypeSchema(EWireType::Int64)),
            "#",
            ysonToSkiffConfig),
        "value expected to be nonempty");
}

class TYsonSkiffConverterTestVariant
    : public ::testing::TestWithParam<std::tuple<ELogicalMetatype, EWireType>>
{
public:
    TLogicalTypePtr VariantLogicalType(const std::vector<TLogicalTypePtr>& elements)
    {
        auto [metatype, wireType] = GetParam();
        if (metatype == ELogicalMetatype::VariantTuple) {
            return VariantTupleLogicalType(elements);
        } else {
            std::vector<TStructField> fields;
            for (size_t i = 0; i < elements.size(); ++i) {
                fields.push_back({
                    .Name = Format("field%v", i),
                    .StableName = Format("field%v", i),
                    .Type = elements[i],
                });
            }
            return VariantStructLogicalType(std::move(fields));
        }
    }

    std::shared_ptr<TSkiffSchema> VariantSkiffSchema(std::vector<std::shared_ptr<TSkiffSchema>> elements)
    {
        for (size_t i = 0; i < elements.size(); ++i) {
            elements[i]->SetName(Format("field%v", i));
        }
        auto [metatype, wireType] = GetParam();
        if (wireType == EWireType::Variant8) {
            return CreateVariant8Schema(std::move(elements));
        } else if (wireType == EWireType::Variant16) {
            return CreateVariant16Schema(std::move(elements));
        } else if (wireType == EWireType::VariantVar) {
            return CreateVariantVarSchema(std::move(elements));
        }
        YT_ABORT();
    }

    std::string MakeVariantTagHex(ui8 tag) const
    {
        auto [metatype, wireType] = GetParam();
        if (wireType == EWireType::Variant8) {
            return AsciiStringToLower(HexEncode(&tag, sizeof(tag)));
        } else if (wireType == EWireType::Variant16) {
            ui16 variant16Tag = tag;
            return AsciiStringToLower(HexEncode(&variant16Tag, sizeof(variant16Tag)));
        } else if (wireType == EWireType::VariantVar) {
            std::array<char, MaxVarInt32Size> buffer;
            int size = WriteVarInt32(buffer.data(), tag);
            return AsciiStringToLower(HexEncode(buffer.data(), size));
        }
        YT_ABORT();
    }
};

TEST_P(TYsonSkiffConverterTestVariant, Variant)
{
    CHECK_BIDIRECTIONAL_CONVERSION(
        VariantLogicalType({
            Int64(),
            Bool()
        }),
        VariantSkiffSchema({
            CreateSimpleTypeSchema(EWireType::Int64),
            CreateSimpleTypeSchema(EWireType::Boolean),
        }),
        "[0;42;]",
        MakeVariantTagHex(0) + "2a000000" "00000000");

    CHECK_BIDIRECTIONAL_CONVERSION(
        VariantLogicalType({
            Int64(),
            Bool()
        }),
        VariantSkiffSchema({
            CreateSimpleTypeSchema(EWireType::Int64),
            CreateSimpleTypeSchema(EWireType::Boolean),
        }),
        "[1;%true;]",
        MakeVariantTagHex(1) + "01");
}

TEST_P(TYsonSkiffConverterTestVariant, MalformedVariants)
{
    auto logicalType = VariantLogicalType({
        Bool(),
        Int64(),
    });
    auto skiffSchema = VariantSkiffSchema({
        CreateSimpleTypeSchema(EWireType::Boolean),
        CreateSimpleTypeSchema(EWireType::Int64),
    });

    EXPECT_THROW_WITH_SUBSTRING(ConvertYsonHex(logicalType, skiffSchema, "[2; 42]"), "Yson to Skiff conversion error");
    EXPECT_THROW_WITH_SUBSTRING(ConvertYsonHex(logicalType, skiffSchema, "[]"), "Yson to Skiff conversion error");
    EXPECT_THROW_WITH_SUBSTRING(ConvertYsonHex(logicalType, skiffSchema, "[0]"), "Yson to Skiff conversion error");

    EXPECT_THROW_WITH_SUBSTRING(ConvertHexToTextYson(logicalType, skiffSchema, MakeVariantTagHex(2) + "00"),
        "Skiff to Yson conversion error");

    auto [metatype, wireType] = GetParam();
    if (wireType == EWireType::VariantVar) {
        EXPECT_THROW_WITH_SUBSTRING(ConvertHexToTextYson(logicalType, skiffSchema, "01" "00"),
            "Variant tag -1 of wire type \"variant_var\" is out of range [0, 2)");
    }
}

INSTANTIATE_TEST_SUITE_P(
    Variants,
    TYsonSkiffConverterTestVariant,
    ::testing::Combine(
        ::testing::ValuesIn({ELogicalMetatype::VariantStruct, ELogicalMetatype::VariantTuple}),
        ::testing::ValuesIn({EWireType::Variant8, EWireType::Variant16, EWireType::VariantVar}))
);

////////////////////////////////////////////////////////////////////////////////

TEST(TYsonSkiffConverterTest, AggregateState)
{
    auto sumAggregate = AggregateState(EAggregateFunction::Sum, Int32());
    CHECK_BIDIRECTIONAL_CONVERSION(
        sumAggregate,
        CreateSimpleTypeSchema(EWireType::Int64),
        "42",
        "2a00000000000000");

    auto avgAggregate = AggregateState(EAggregateFunction::Avg, Int8());
    CHECK_BIDIRECTIONAL_CONVERSION(
        avgAggregate,
        CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::Int64)->SetName("sum"),
            CreateSimpleTypeSchema(EWireType::Int64)->SetName("count"),
        }),
        "[6;3;]",
        "0600000000000000" "0300000000000000");
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFormats
