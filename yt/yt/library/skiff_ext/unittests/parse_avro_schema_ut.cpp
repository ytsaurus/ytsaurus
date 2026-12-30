#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/library/skiff_ext/parse_avro_schema.h>
#include <yt/yt/library/skiff_ext/schema_match.h>

#include <yt/yt/core/yson/string.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>

#include <library/cpp/skiff/skiff_schema.h>

#include <library/cpp/yt/string/string_builder.h>

#include <string>
#include <utility>
#include <variant>
#include <vector>

namespace NYT {
namespace {

using namespace NSkiff;
using namespace NSkiffExt;
using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

struct TAcceptedAvroSchemaCase
{
    std::string CaseName;
    std::string AvroSchema;
    TSkiffSchemaPtr ExpectedSkiffSchema;
};

struct TRegexPattern
{
    std::string Value;
};

using TExpectedErrorMessage = std::variant<std::string, TRegexPattern>;

struct TRejectedAvroSchemaCase
{
    std::string CaseName;
    std::string AvroSchema;
    std::vector<TExpectedErrorMessage> ExpectedErrorMessages;
};

const std::string RegistryError = R"(Error parsing Avro schema "schema")";

constexpr auto GetCaseName = [] (const auto& info) {
    return info.param.CaseName;
};

TSkiffSchemaPtr ConvertAvroSchema(const INodePtr& avroSchema)
{
    auto avroSchemaRegistry = BuildYsonNodeFluently()
        .BeginMap()
            .Item("schema").Value(avroSchema)
        .EndMap();
    auto tableSkiffSchemas = BuildYsonNodeFluently()
        .BeginList()
            .Item().Value("$schema")
        .EndList();
    auto skiffSchemas = ParseSkiffSchemas(
        /*skiffSchemaRegistry*/ nullptr,
        avroSchemaRegistry->AsMap(),
        tableSkiffSchemas->AsList());
    YT_VERIFY(skiffSchemas.size() == 1);
    return skiffSchemas[0];
}

class TAcceptedAvroSchemaTest
    : public ::testing::TestWithParam<TAcceptedAvroSchemaCase>
{ };

TEST_P(TAcceptedAvroSchemaTest, Convert)
{
    const auto& testCase = GetParam();
    auto avroSchema = ConvertToNode(TYsonStringBuf(testCase.AvroSchema));
    auto actualSchema = ConvertAvroSchema(avroSchema);
    ASSERT_TRUE(testCase.ExpectedSkiffSchema);
    EXPECT_TRUE(*actualSchema == *testCase.ExpectedSkiffSchema)
        << "Expected: " << GetShortDebugString(testCase.ExpectedSkiffSchema, /*includeNames*/ true)
        << "\nActual: " << GetShortDebugString(actualSchema, /*includeNames*/ true);
}

void ExpectAvroSchemaError(
    const std::string& avroSchema,
    const std::vector<TExpectedErrorMessage>& expectedMessages)
{
    auto node = ConvertToNode(TYsonStringBuf(avroSchema));
    try {
        ConvertAvroSchema(node);
        ADD_FAILURE() << "Expected schema to be rejected: " << avroSchema;
    } catch (const TErrorException& ex) {
        std::vector<std::string> messages;
        TraverseError(
            ex.Error(),
            [&] (const TError& error, const int depth) {
                EXPECT_EQ(std::ssize(messages), depth) << "Expected a single chain of causes";
                messages.push_back(error.GetMessage());
            });
        ASSERT_EQ(messages.size(), expectedMessages.size());
        for (int depth = 0; depth < std::ssize(messages); ++depth) {
            SCOPED_TRACE(::testing::Message() << "Error depth " << depth);
            const auto& expected = expectedMessages[depth];
            if (std::holds_alternative<std::string>(expected)) {
                EXPECT_EQ(messages[depth], std::get<std::string>(expected));
            } else {
                EXPECT_THAT(
                    messages[depth],
                    ::testing::MatchesRegex(std::get<TRegexPattern>(expected).Value));
            }
        }
    }
}

class TRejectedAvroSchemaTest
    : public ::testing::TestWithParam<TRejectedAvroSchemaCase>
{ };

TEST_P(TRejectedAvroSchemaTest, Convert)
{
    const auto& testCase = GetParam();
    ExpectAvroSchemaError(testCase.AvroSchema, testCase.ExpectedErrorMessages);
}

////////////////////////////////////////////////////////////////////////////////

TAcceptedAvroSchemaCase MakePrimitiveType(const std::string& keyword, const EWireType wireType)
{
    return {
        .CaseName = keyword,
        .AvroSchema = keyword,
        .ExpectedSkiffSchema = CreateSimpleTypeSchema(wireType),
    };
}

const TAcceptedAvroSchemaCase PrimitiveTypes[] = {
    MakePrimitiveType("null", EWireType::Nothing),
    MakePrimitiveType("boolean", EWireType::Boolean),
    MakePrimitiveType("int", EWireType::VarInt32),
    MakePrimitiveType("long", EWireType::VarInt64),
    MakePrimitiveType("float", EWireType::Float),
    MakePrimitiveType("double", EWireType::Double),
    MakePrimitiveType("bytes", EWireType::StringVar),
    MakePrimitiveType("string", EWireType::Utf8Var),
};

TSkiffSchemaPtr CreateExpectedEnumSchema(const int symbolCount)
{
    TSkiffSchemaList children;
    for (int index = 0; index < symbolCount; ++index) {
        children.push_back(CreateSimpleTypeSchema(EWireType::Nothing));
    }
    return CreateVariantVarSchema(children);
}

TAcceptedAvroSchemaCase MakeArray(const TAcceptedAvroSchemaCase& items)
{
    return {
        .CaseName = "array",
        .AvroSchema = Format("{type = array; items = %v}", items.AvroSchema),
        .ExpectedSkiffSchema = CreateRepeatedBlockVarSchema(items.ExpectedSkiffSchema),
    };
}

TAcceptedAvroSchemaCase MakeMap(const TAcceptedAvroSchemaCase& values)
{
    return {
        .CaseName = "map",
        .AvroSchema = Format("{type = map; values = %v}", values.AvroSchema),
        .ExpectedSkiffSchema = CreateRepeatedBlockVarSchema(CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::Utf8Var),
            values.ExpectedSkiffSchema,
        })),
    };
}

TAcceptedAvroSchemaCase MakeNullFirstUnion(const TAcceptedAvroSchemaCase& element)
{
    return {
        .CaseName = Format("null_and_%v", element.CaseName),
        .AvroSchema = Format(R"(["null"; %v])", element.AvroSchema),
        .ExpectedSkiffSchema = CreateVariantVarSchema({
            CreateSimpleTypeSchema(EWireType::Nothing),
            element.ExpectedSkiffSchema,
        }),
    };
}

TAcceptedAvroSchemaCase MakeSingleFieldRecord(const TAcceptedAvroSchemaCase& field)
{
    return {
        .CaseName = Format("%v_field", field.CaseName),
        .AvroSchema = Format(
            "{type = record; name = Record; fields = [{name = field; type = %v}]}",
            field.AvroSchema),
        .ExpectedSkiffSchema = CreateTupleSchema({
            field.ExpectedSkiffSchema->Clone()->SetName("field"),
        }),
    };
}

const auto AllTypeKindsExceptUnion = [] {
    std::vector result(std::begin(PrimitiveTypes), std::end(PrimitiveTypes));
    auto stringType = MakePrimitiveType("string", EWireType::Utf8Var);
    result.insert(
        result.end(),
        {
            MakeArray(stringType),
            MakeMap(stringType),
            {
                .CaseName = "record",
                .AvroSchema = "{type = record; name = Item; fields = [{name = value; type = int}]}",
                .ExpectedSkiffSchema = CreateTupleSchema({
                    CreateSimpleTypeSchema(EWireType::VarInt32)->SetName("value"),
                }),
            },
            {
                .CaseName = "fixed",
                .AvroSchema = "{type = fixed; name = Hash; size = 16}",
                .ExpectedSkiffSchema = CreateStringFixedSchema(16),
            },
            {
                .CaseName = "enum",
                .AvroSchema = "{type = enum; name = Suit; symbols = [SPADES; HEARTS]}",
                .ExpectedSkiffSchema = CreateExpectedEnumSchema(/*symbolCount*/ 2),
            },
        });
    return result;
} ();

std::vector<TAcceptedAvroSchemaCase> MakeAcceptedPrimitiveCases()
{
    std::vector<TAcceptedAvroSchemaCase> result;
    for (const auto& primitive : PrimitiveTypes) {
        result.push_back({
            .CaseName = Format("bare_%v", primitive.CaseName),
            .AvroSchema = Format("%Qv", primitive.AvroSchema),
            .ExpectedSkiffSchema = primitive.ExpectedSkiffSchema,
        });
        result.push_back({
            .CaseName = Format("wrapped_%v", primitive.CaseName),
            .AvroSchema = Format("{type = %Qv}", primitive.AvroSchema),
            .ExpectedSkiffSchema = primitive.ExpectedSkiffSchema,
        });
    }
    return result;
}

INSTANTIATE_TEST_SUITE_P(
    Primitive,
    TAcceptedAvroSchemaTest,
    ::testing::ValuesIn(MakeAcceptedPrimitiveCases()),
    GetCaseName);

TEST(TAvroSchemaTest, InvalidRootNodeType)
{
    auto node = ConvertToNode(TYsonStringBuf("42"));
    try {
        ParseAvroSchema(node);
        ADD_FAILURE() << "Expected an integer schema to be rejected";
    } catch (const TErrorException& ex) {
        EXPECT_EQ(
            ex.Error().GetMessage(),
            R"(Root node has invalid type: expected "string", "map" or "list", actual "int64")");
    }
}

std::vector<TRejectedAvroSchemaCase> MakeRejectedPrimitiveCases()
{
    return {
        {
            .CaseName = "unknown_type_name",
            .AvroSchema = R"(unknown)",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error resolving type reference at /schema",
                R"(Unknown Avro type "unknown")",
            },
        },
        {
            .CaseName = "registry_key_as_type_name",
            .AvroSchema = R"(schema)",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error resolving type reference at /schema",
                R"(Unknown Avro type "schema")",
            },
        },
        {
            .CaseName = "unknown_wrapped_type_name",
            .AvroSchema = R"({type = unknown})",
            .ExpectedErrorMessages = {
                RegistryError,
                R"(Invalid type "unknown" at /schema/type: )"
                "expected a primitive or complex type keyword; "
                R"(use the string "unknown" for a named type reference)",
            },
        },
        {
            .CaseName = "missing_type",
            .AvroSchema = R"({no_type = test})",
            .ExpectedErrorMessages = {
                RegistryError,
                R"(Node /schema has no child with key "type")",
            },
        },
        {
            .CaseName = "integer_type",
            .AvroSchema = R"({type = 42})",
            .ExpectedErrorMessages = {
                RegistryError,
                R"(Node /schema/type has invalid type: expected "string", actual "int64")",
            },
        },
        {
            .CaseName = "integer_schema",
            .AvroSchema = R"(42)",
            .ExpectedErrorMessages = {
                RegistryError,
                "Node /schema has invalid type: "
                R"(expected "string", "map" or "list", actual "int64")",
            },
        },
        {
            .CaseName = "null_schema",
            .AvroSchema = R"(#)",
            .ExpectedErrorMessages = {
                RegistryError,
                "Node /schema has invalid type: "
                R"(expected "string", "map" or "list", actual "entity")",
            },
        },
        {
            .CaseName = "object_valued_type",
            .AvroSchema = R"({type = {type = int}})",
            .ExpectedErrorMessages = {
                RegistryError,
                R"(Node /schema/type has invalid type: expected "string", actual "map")",
            },
        },
        {
            .CaseName = "array_valued_type",
            .AvroSchema = R"({type = ["null"; int]})",
            .ExpectedErrorMessages = {
                RegistryError,
                R"(Node /schema/type has invalid type: expected "string", actual "list")",
            },
        },
    };
}

INSTANTIATE_TEST_SUITE_P(
    Primitive,
    TRejectedAvroSchemaTest,
    ::testing::ValuesIn(MakeRejectedPrimitiveCases()),
    GetCaseName);

////////////////////////////////////////////////////////////////////////////////

struct TComplexTypeKeywordCase
{
    std::string Keyword;
    std::string CapitalizedKeyword;
    std::string Attributes;
    TSkiffSchemaPtr ExpectedSkiffSchema;
};

const TComplexTypeKeywordCase ComplexTypeKeywords[] = {
    {.Keyword = "record", .CapitalizedKeyword = "Record", .Attributes = "name = R; fields = []", .ExpectedSkiffSchema = CreateTupleSchema({})},
    {.Keyword = "enum", .CapitalizedKeyword = "Enum", .Attributes = "name = E; symbols = [A]", .ExpectedSkiffSchema = CreateExpectedEnumSchema(/*symbolCount*/ 1)},
    {.Keyword = "array", .CapitalizedKeyword = "Array", .Attributes = "items = long", .ExpectedSkiffSchema = CreateRepeatedBlockVarSchema(
        CreateSimpleTypeSchema(EWireType::VarInt64)),
    },
    {.Keyword = "map", .CapitalizedKeyword = "Map", .Attributes = "values = long", .ExpectedSkiffSchema = CreateRepeatedBlockVarSchema(CreateTupleSchema({
        CreateSimpleTypeSchema(EWireType::Utf8Var),
        CreateSimpleTypeSchema(EWireType::VarInt64),
    })),
    },
    {.Keyword = "fixed", .CapitalizedKeyword = "Fixed", .Attributes = "name = F; size = 1", .ExpectedSkiffSchema = CreateStringFixedSchema(1)},
};

std::vector<TAcceptedAvroSchemaCase> MakeAcceptedComplexTypeKeywordCases()
{
    std::vector<TAcceptedAvroSchemaCase> result;
    for (const auto& type : ComplexTypeKeywords) {
        result.push_back({
            .CaseName = type.Keyword,
            .AvroSchema = Format("{type = %v; %v}", type.Keyword, type.Attributes),
            .ExpectedSkiffSchema = type.ExpectedSkiffSchema,
        });
    }
    return result;
}

INSTANTIATE_TEST_SUITE_P(
    ComplexTypeKeyword,
    TAcceptedAvroSchemaTest,
    ::testing::ValuesIn(MakeAcceptedComplexTypeKeywordCases()),
    GetCaseName);

std::vector<TRejectedAvroSchemaCase> MakeRejectedComplexTypeKeywordCases()
{
    std::vector<TRejectedAvroSchemaCase> result;
    for (const auto& type : ComplexTypeKeywords) {
        result.push_back({
            .CaseName = type.CapitalizedKeyword,
            .AvroSchema = Format("{type = %v; %v}", type.CapitalizedKeyword, type.Attributes),
            .ExpectedErrorMessages = {
                RegistryError,
                Format("Invalid type %Qv at /schema/type: expected a primitive or complex "
                    "type keyword; use the string %Qv for a named type reference",
                    type.CapitalizedKeyword,
                    type.CapitalizedKeyword),
            },
        });
    }
    return result;
}

INSTANTIATE_TEST_SUITE_P(
    ComplexTypeKeyword,
    TRejectedAvroSchemaTest,
    ::testing::ValuesIn(MakeRejectedComplexTypeKeywordCases()),
    GetCaseName);

////////////////////////////////////////////////////////////////////////////////

std::vector<TAcceptedAvroSchemaCase> MakeAcceptedRecordCases()
{
    std::vector<TAcceptedAvroSchemaCase> result{
        {
            .CaseName = "several_fields",
            .AvroSchema = R"({
                type = record;
                name = User;
                fields = [
                    {name = id; type = long};
                    {name = name; type = string};
                    {name = age; type = ["null"; int]};
                ];
            })",
            .ExpectedSkiffSchema = CreateTupleSchema({
                CreateSimpleTypeSchema(EWireType::VarInt64)->SetName("id"),
                CreateSimpleTypeSchema(EWireType::Utf8Var)->SetName("name"),
                CreateVariantVarSchema({
                    CreateSimpleTypeSchema(EWireType::Nothing),
                    CreateSimpleTypeSchema(EWireType::VarInt32),
                })->SetName("age"),
            }),
        },
        {
            .CaseName = "nested_record",
            .AvroSchema = R"({
                type = record;
                name = Outer;
                fields = [
                    {name = label; type = string};
                    {
                        name = inner;
                        type = {
                            type = record;
                            name = Inner;
                            fields = [{name = value; type = int}];
                        };
                    };
                ];
            })",
            .ExpectedSkiffSchema = CreateTupleSchema({
                CreateSimpleTypeSchema(EWireType::Utf8Var)->SetName("label"),
                CreateTupleSchema({CreateSimpleTypeSchema(EWireType::VarInt32)->SetName("value")})
                    ->SetName("inner"),
            }),
        },
        {
            .CaseName = "no_fields",
            .AvroSchema = R"({type = record; name = Empty; fields = []})",
            .ExpectedSkiffSchema = CreateTupleSchema({}),
        },
        {
            .CaseName = "field_name_repeated_in_nested_record",
            .AvroSchema = R"({
                type = record;
                name = Outer;
                fields = [
                    {
                        name = value;
                        type = {
                            type = record;
                            name = Inner;
                            fields = [{name = value; type = int}];
                        };
                    };
                ];
            })",
            .ExpectedSkiffSchema = CreateTupleSchema({
                CreateTupleSchema({CreateSimpleTypeSchema(EWireType::VarInt32)->SetName("value")})
                    ->SetName("value"),
            }),
        },
        {
            .CaseName = "union_field",
            .AvroSchema = R"({
                type = record;
                name = Record;
                fields = [{name = field; type = ["null"; int]}]
            })",
            .ExpectedSkiffSchema = CreateTupleSchema({
                CreateVariantVarSchema({
                    CreateSimpleTypeSchema(EWireType::Nothing),
                    CreateSimpleTypeSchema(EWireType::VarInt32),
                })->SetName("field"),
            }),
        },
    };
    for (const auto& type : AllTypeKindsExceptUnion) {
        result.push_back(MakeSingleFieldRecord(type));
    }
    return result;
}

INSTANTIATE_TEST_SUITE_P(
    Record,
    TAcceptedAvroSchemaTest,
    ::testing::ValuesIn(MakeAcceptedRecordCases()),
    GetCaseName);

std::vector<TRejectedAvroSchemaCase> MakeRejectedRecordCases()
{
    return {
        {
            .CaseName = "field_without_name",
            .AvroSchema = R"({type = record; name = User; fields = [{type = string}]})",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/0",
                "Missing required parameter /schema/fields/0/name",
            },
        },
        {
            .CaseName = "field_without_type",
            .AvroSchema = R"({type = record; name = User; fields = [{name = id}]})",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/0",
                "Missing required parameter /schema/fields/0/type",
            },
        },
        {
            .CaseName = "string_instead_of_field_list",
            .AvroSchema = R"({type = record; name = User; fields = "id, name"})",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error loading parameter /schema/fields",
                R"(Node /schema/fields has invalid type: expected "list", actual "string")",
            },
        },
        {
            .CaseName = "string_instead_of_field",
            .AvroSchema = R"({type = record; name = User; fields = [id]})",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/0",
                R"(Node /schema/fields/0 has invalid type: expected "map", actual "string")",
            },
        },
        {
            .CaseName = "missing_fields",
            .AvroSchema = R"({type = record; name = User})",
            .ExpectedErrorMessages = {RegistryError, "Missing required parameter /schema/fields"},
        },
        {
            .CaseName = "duplicate_field_names",
            .AvroSchema = R"({
                type = record;
                name = User;
                fields = [
                    {name = id; type = int};
                    {name = id; type = long}
                ]
            })",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/1",
                R"(Record field names must be unique: duplicate field "id")",
            },
        },
        {
            .CaseName = "duplicate_field_after_intervening_fields",
            .AvroSchema = R"({
                type = record;
                name = Row;
                fields = [
                    {name = customer_account_identifier; type = long};
                    {name = customer_payment_identifier; type = long};
                    {name = customer_invoice_identifier; type = long};
                    {name = customer_account_identifier; type = Missing};
                ];
            })",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/3",
                "Record field names must be unique: "
                R"(duplicate field "customer_account_identifier")",
            },
        },
        {
            .CaseName = "bare_enum_field_type",
            .AvroSchema = R"({
                type = record;
                name = User;
                fields = [{name = field; type = enum; symbols = [SPADES]}]
            })",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/0",
                "Error resolving type reference at /schema/fields/0/type",
                R"(Unknown Avro type "enum")",
            },
        },
        {
            .CaseName = "bare_record_field_type",
            .AvroSchema = R"({
                type = record;
                name = User;
                fields = [{name = field; type = record; fields = []}]
            })",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/0",
                "Error resolving type reference at /schema/fields/0/type",
                R"(Unknown Avro type "record")",
            },
        },
    };
}

INSTANTIATE_TEST_SUITE_P(
    Record,
    TRejectedAvroSchemaTest,
    ::testing::ValuesIn(MakeRejectedRecordCases()),
    GetCaseName);

////////////////////////////////////////////////////////////////////////////////

std::vector<TAcceptedAvroSchemaCase> MakeAcceptedEnumCases()
{
    return {
        {
            .CaseName = "two_symbols",
            .AvroSchema = R"({type = enum; name = Suit; symbols = [SPADES; HEARTS]})",
            .ExpectedSkiffSchema = CreateExpectedEnumSchema(/*symbolCount*/ 2),
        },
        {
            .CaseName = "single_symbol",
            .AvroSchema = R"({type = enum; name = Suit; symbols = [SPADES]})",
            .ExpectedSkiffSchema = CreateExpectedEnumSchema(/*symbolCount*/ 1),
        },
        {
            .CaseName = "symbols_with_underscores_and_digits",
            .AvroSchema = R"({type = enum; name = Code; symbols = ["_A1B2_"; "B4324"; "_123"]})",
            .ExpectedSkiffSchema = CreateExpectedEnumSchema(/*symbolCount*/ 3),
        },
        {
            .CaseName = "keywords_as_symbols",
            .AvroSchema = R"({type = enum; name = Reserved; symbols = [default; class; int]})",
            .ExpectedSkiffSchema = CreateExpectedEnumSchema(/*symbolCount*/ 3),
        },
        {
            .CaseName = "no_symbols",
            .AvroSchema = R"({type = enum; name = Empty; symbols = []})",
            .ExpectedSkiffSchema = CreateExpectedEnumSchema(/*symbolCount*/ 0),
        },
    };
}

INSTANTIATE_TEST_SUITE_P(
    Enum,
    TAcceptedAvroSchemaTest,
    ::testing::ValuesIn(MakeAcceptedEnumCases()),
    GetCaseName);

std::vector<TRejectedAvroSchemaCase> MakeRejectedEnumCases()
{
    std::vector<TRejectedAvroSchemaCase> result{
        {
            .CaseName = "missing_symbols",
            .AvroSchema = R"({type = enum; name = Suit})",
            .ExpectedErrorMessages = {RegistryError, "Missing required parameter /schema/symbols"},
        },
        {
            .CaseName = "string_instead_of_symbol_list",
            .AvroSchema = R"({type = enum; name = Suit; symbols = "SPADES HEARTS"})",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error loading parameter /schema/symbols",
                R"(Node /schema/symbols has invalid type: expected "list", actual "string")",
            },
        },
        {
            .CaseName = "duplicate_symbols",
            .AvroSchema = R"({type = enum; name = Suit; symbols = [SPADES; SPADES]})",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error validating enum symbols at /schema/symbols/1",
                R"(Enum symbols must be unique: duplicate symbol "SPADES")",
            },
        },
        {
            .CaseName = "duplicate_symbol_in_record_field",
            .AvroSchema = R"({
                type = record;
                name = Order;
                fields = [
                    {name = id; type = long};
                    {
                        name = status;
                        type = {type = enum; name = Status; symbols = [PENDING; PAID; PENDING]}
                    };
                ];
            })",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/1",
                "Error validating enum symbols at /schema/fields/1/type/symbols/2",
                R"(Enum symbols must be unique: duplicate symbol "PENDING")",
            },
        },
        {
            .CaseName = "duplicate_symbol_in_map_inside_array",
            .AvroSchema = R"({
                type = array;
                items = {
                    type = map;
                    values = {type = enum; name = Code; symbols = [A; B; A]}
                }
            })",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing array item schema at /schema/items",
                "Error parsing map value schema at /schema/items/values",
                "Error validating enum symbols at /schema/items/values/symbols/2",
                R"(Enum symbols must be unique: duplicate symbol "A")",
            },
        },
        {
            .CaseName = "integer_symbol",
            .AvroSchema = R"({type = enum; name = Suit; symbols = [SPADES; 16]})",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error loading parameter /schema/symbols",
                "Error reading parameter /schema/symbols/1",
                R"(Node /schema/symbols/1 has invalid type: expected "string", actual "int64")",
            },
        },
    };

    struct TInvalidSymbol
    {
        std::string Description;
        std::string Symbol;
        std::string ExpectedError;
    };
    const TInvalidSymbol invalidSymbols[] = {
        {.Description = "empty_symbol", .Symbol = "", .ExpectedError = R"(Invalid enum symbol "": expected a nonempty name)"},
        {
            .Description = "symbol_with_space",
            .Symbol = "white space",
            .ExpectedError = R"(Invalid enum symbol "white space" at byte offset 5: )"
                R"(expected [A-Za-z0-9_], got " ")",
        },
        {
            .Description = "symbol_starting_with_digit",
            .Symbol = "0nope",
            .ExpectedError = R"(Invalid enum symbol "0nope" at byte offset 0: expected [A-Za-z_], got "0")",
        },
        {
            .Description = "symbol_with_dash",
            .Symbol = "also-bad-symbol",
            .ExpectedError = R"(Invalid enum symbol "also-bad-symbol" at byte offset 4: )"
                R"(expected [A-Za-z0-9_], got "-")",
        },
        {
            .Description = "symbol_with_dot",
            .Symbol = "X.Y",
            .ExpectedError = R"(Invalid enum symbol "X.Y" at byte offset 1: expected [A-Za-z0-9_], got ".")",
        },
    };
    for (const auto& [description, symbol, error] : invalidSymbols) {
        result.push_back({
            .CaseName = description,
            .AvroSchema = Format("{type = enum; name = Suit; symbols = [%Qv]}", symbol),
            .ExpectedErrorMessages = {
                RegistryError,
                "Error validating enum symbols at /schema/symbols/0",
                error,
            },
        });
    }
    return result;
}

INSTANTIATE_TEST_SUITE_P(
    Enum,
    TRejectedAvroSchemaTest,
    ::testing::ValuesIn(MakeRejectedEnumCases()),
    GetCaseName);

////////////////////////////////////////////////////////////////////////////////

std::vector<TAcceptedAvroSchemaCase> MakeAcceptedFixedCases()
{
    return {
        {
            .CaseName = "positive_size",
            .AvroSchema = R"({type = fixed; name = Hash; size = 16})",
            .ExpectedSkiffSchema = CreateStringFixedSchema(16),
        },
        {
            .CaseName = "zero_size",
            .AvroSchema = R"({type = fixed; name = Empty; size = 0})",
            .ExpectedSkiffSchema = CreateStringFixedSchema(0),
        },
    };
}

INSTANTIATE_TEST_SUITE_P(
    Fixed,
    TAcceptedAvroSchemaTest,
    ::testing::ValuesIn(MakeAcceptedFixedCases()),
    GetCaseName);

std::vector<TRejectedAvroSchemaCase> MakeRejectedFixedCases()
{
    std::vector<TRejectedAvroSchemaCase> result{
        {
            .CaseName = "missing_size",
            .AvroSchema = R"({type = fixed; name = Hash})",
            .ExpectedErrorMessages = {RegistryError, "Missing required parameter /schema/size"},
        },
        {
            .CaseName = "negative_size",
            .AvroSchema = R"({type = fixed; name = Hash; size = -1})",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing fixed at /schema",
                TRegexPattern{
                    R"(.+:[0-9]+: "string_fixed" size -1 is out of range )"
                    R"(\[0, 4294967295\])",
                },
            },
        },
    };

    const std::pair<std::string, std::string> invalidSizes[] = {
        {"fractional", "0.2"},
        {"non_numeric_string", "something"},
        {"numeric_string", R"("16")"},
    };
    for (const auto& [description, size] : invalidSizes) {
        result.push_back({
            .CaseName = Format("%v_size", description),
            .AvroSchema = Format("{type = fixed; name = Hash; size = %v}", size),
            .ExpectedErrorMessages = {
                RegistryError,
                "Error reading parameter /schema/size",
                R"("long" cannot be parsed from not integer)",
            },
        });
    }
    return result;
}

INSTANTIATE_TEST_SUITE_P(
    Fixed,
    TRejectedAvroSchemaTest,
    ::testing::ValuesIn(MakeRejectedFixedCases()),
    GetCaseName);

////////////////////////////////////////////////////////////////////////////////

std::vector<TAcceptedAvroSchemaCase> MakeAcceptedArrayCases()
{
    std::vector<TAcceptedAvroSchemaCase> result{
        {
            .CaseName = "item_type_union",
            .AvroSchema = R"({type = array; items = ["null"; int]})",
            .ExpectedSkiffSchema = CreateRepeatedBlockVarSchema(CreateVariantVarSchema({
                CreateSimpleTypeSchema(EWireType::Nothing),
                CreateSimpleTypeSchema(EWireType::VarInt32),
            })),
        },
    };
    for (const auto& type : AllTypeKindsExceptUnion) {
        auto array = MakeArray(type);
        array.CaseName = Format("item_type_%v", type.CaseName);
        result.push_back(std::move(array));
    }
    return result;
}

INSTANTIATE_TEST_SUITE_P(
    Array,
    TAcceptedAvroSchemaTest,
    ::testing::ValuesIn(MakeAcceptedArrayCases()),
    GetCaseName);

std::vector<TRejectedAvroSchemaCase> MakeRejectedArrayCases()
{
    return {
        {
            .CaseName = "missing_items",
            .AvroSchema = R"({type = array})",
            .ExpectedErrorMessages = {RegistryError, "Missing required parameter /schema/items"},
        },
        {
            .CaseName = "unknown_items_type",
            .AvroSchema = R"({type = array; items = unknown})",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing array item schema at /schema/items",
                "Error resolving type reference at /schema/items",
                R"(Unknown Avro type "unknown")",
            },
        },
        {
            .CaseName = "integer_items",
            .AvroSchema = R"({type = array; items = 3})",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing array item schema at /schema/items",
                "Node /schema/items has invalid type: "
                R"(expected "string", "map" or "list", actual "int64")",
            },
        },
    };
}

INSTANTIATE_TEST_SUITE_P(
    Array,
    TRejectedAvroSchemaTest,
    ::testing::ValuesIn(MakeRejectedArrayCases()),
    GetCaseName);

////////////////////////////////////////////////////////////////////////////////

std::vector<TAcceptedAvroSchemaCase> MakeAcceptedMapCases()
{
    std::vector<TAcceptedAvroSchemaCase> result{
        {
            .CaseName = "value_type_union",
            .AvroSchema = R"({type = map; values = ["null"; long]})",
            .ExpectedSkiffSchema = CreateRepeatedBlockVarSchema(CreateTupleSchema({
                CreateSimpleTypeSchema(EWireType::Utf8Var),
                CreateVariantVarSchema({
                    CreateSimpleTypeSchema(EWireType::Nothing),
                    CreateSimpleTypeSchema(EWireType::VarInt64),
                }),
            })),
        },
    };
    for (const auto& type : AllTypeKindsExceptUnion) {
        auto map = MakeMap(type);
        map.CaseName = Format("value_type_%v", type.CaseName);
        result.push_back(std::move(map));
    }
    return result;
}

INSTANTIATE_TEST_SUITE_P(
    Map,
    TAcceptedAvroSchemaTest,
    ::testing::ValuesIn(MakeAcceptedMapCases()),
    GetCaseName);

std::vector<TRejectedAvroSchemaCase> MakeRejectedMapCases()
{
    return {
        {
            .CaseName = "missing_values",
            .AvroSchema = R"({type = map})",
            .ExpectedErrorMessages = {RegistryError, "Missing required parameter /schema/values"},
        },
        {
            .CaseName = "unknown_values_type",
            .AvroSchema = R"({type = map; values = unknown})",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing map value schema at /schema/values",
                "Error resolving type reference at /schema/values",
                R"(Unknown Avro type "unknown")",
            },
        },
    };
}

INSTANTIATE_TEST_SUITE_P(
    Map,
    TRejectedAvroSchemaTest,
    ::testing::ValuesIn(MakeRejectedMapCases()),
    GetCaseName);

////////////////////////////////////////////////////////////////////////////////

std::vector<TAcceptedAvroSchemaCase> MakeAcceptedUnionCases()
{
    std::vector<TAcceptedAvroSchemaCase> result{
        {
            .CaseName = "fixed_named_union",
            .AvroSchema = R"(["null"; {type = fixed; name = union; size = 4}])",
            .ExpectedSkiffSchema = CreateVariantVarSchema({
                CreateSimpleTypeSchema(EWireType::Nothing),
                CreateStringFixedSchema(4),
            }),
        },
        {
            .CaseName = "fixed_named_array_and_array",
            .AvroSchema = R"([
                {type = fixed; name = array; size = 4};
                {type = array; items = long}
            ])",
            .ExpectedSkiffSchema = CreateVariantVarSchema({
                CreateStringFixedSchema(4),
                CreateRepeatedBlockVarSchema(CreateSimpleTypeSchema(EWireType::VarInt64)),
            }),
        },
        {
            .CaseName = "array_and_reference_to_fixed_named_array",
            .AvroSchema = R"({
                type = record;
                name = Row;
                fields = [
                    {name = first; type = {type = fixed; name = array; size = 4}};
                    {name = second; type = [{type = array; items = long}; array]};
                ];
            })",
            .ExpectedSkiffSchema = CreateTupleSchema({
                CreateStringFixedSchema(4)->SetName("first"),
                CreateVariantVarSchema({
                    CreateRepeatedBlockVarSchema(CreateSimpleTypeSchema(EWireType::VarInt64)),
                    CreateStringFixedSchema(4),
                })->SetName("second"),
            }),
        },
        {
            .CaseName = "bytes_and_string",
            .AvroSchema = R"([bytes; string])",
            .ExpectedSkiffSchema = CreateVariantVarSchema({
                CreateSimpleTypeSchema(EWireType::StringVar),
                CreateSimpleTypeSchema(EWireType::Utf8Var),
            }),
        },
        {
            .CaseName = "null_second",
            .AvroSchema = R"([int; "null"])",
            .ExpectedSkiffSchema = CreateVariantVarSchema({
                CreateSimpleTypeSchema(EWireType::VarInt32),
                CreateSimpleTypeSchema(EWireType::Nothing),
            }),
        },
        {
            .CaseName = "null_between_other_elements",
            .AvroSchema = R"([string; "null"; long])",
            .ExpectedSkiffSchema = CreateVariantVarSchema({
                CreateSimpleTypeSchema(EWireType::Utf8Var),
                CreateSimpleTypeSchema(EWireType::Nothing),
                CreateSimpleTypeSchema(EWireType::VarInt64),
            }),
        },
        {
            .CaseName = "no_null_element",
            .AvroSchema = R"([boolean; double; {type = array; items = bytes}])",
            .ExpectedSkiffSchema = CreateVariantVarSchema({
                CreateSimpleTypeSchema(EWireType::Boolean),
                CreateSimpleTypeSchema(EWireType::Double),
                CreateRepeatedBlockVarSchema(CreateSimpleTypeSchema(EWireType::StringVar)),
            }),
        },
        {
            .CaseName = "two_fixed",
            .AvroSchema = R"([
                {type = fixed; name = Ipv6; size = 16};
                {type = fixed; name = Ipv4; size = 4};
            ])",
            .ExpectedSkiffSchema = CreateVariantVarSchema({
                CreateStringFixedSchema(16),
                CreateStringFixedSchema(4),
            }),
        },
        {
            .CaseName = "two_records",
            .AvroSchema = R"([
                {type = record; name = First; fields = [{name = value; type = int}]};
                {type = record; name = Second; fields = [{name = value; type = string}]};
            ])",
            .ExpectedSkiffSchema = CreateVariantVarSchema({
                CreateTupleSchema({CreateSimpleTypeSchema(EWireType::VarInt32)->SetName("value")}),
                CreateTupleSchema({CreateSimpleTypeSchema(EWireType::Utf8Var)->SetName("value")}),
            }),
        },
        {
            .CaseName = "wrapped_primitive_element",
            .AvroSchema = R"([int; {type = boolean}])",
            .ExpectedSkiffSchema = CreateVariantVarSchema({
                CreateSimpleTypeSchema(EWireType::VarInt32),
                CreateSimpleTypeSchema(EWireType::Boolean),
            }),
        },
        {
            .CaseName = "single_element",
            .AvroSchema = R"([int])",
            .ExpectedSkiffSchema = CreateVariantVarSchema({
                CreateSimpleTypeSchema(EWireType::VarInt32),
            }),
        },
        {
            .CaseName = "single_null_element",
            .AvroSchema = R"(["null"])",
            .ExpectedSkiffSchema = CreateVariantVarSchema({
                CreateSimpleTypeSchema(EWireType::Nothing),
            }),
        },
        {
            .CaseName = "union_in_record_element",
            .AvroSchema = R"([
                "null";
                {type = record; name = Wrapper; fields = [{name = value; type = ["null"; int]}]};
            ])",
            .ExpectedSkiffSchema = CreateVariantVarSchema({
                CreateSimpleTypeSchema(EWireType::Nothing),
                CreateTupleSchema({
                    CreateVariantVarSchema({
                        CreateSimpleTypeSchema(EWireType::Nothing),
                        CreateSimpleTypeSchema(EWireType::VarInt32),
                    })->SetName("value"),
                }),
            }),
        },
        {
            .CaseName = "no_elements",
            .AvroSchema = R"([])",
            .ExpectedSkiffSchema = CreateVariantVarSchema({}),
        },
    };
    for (const auto& primitive : PrimitiveTypes) {
        if (primitive.AvroSchema != "null") {
            result.push_back(MakeNullFirstUnion(primitive));
        }
    }
    {
        TStringBuilder unionSchema;
        unionSchema.AppendChar('[');
        TSkiffSchemaList elements;
        for (const auto& type : AllTypeKindsExceptUnion) {
            unionSchema.AppendFormat("%v;", type.AvroSchema);
            elements.push_back(type.ExpectedSkiffSchema);
        }
        unionSchema.AppendChar(']');
        result.push_back({
            .CaseName = "every_type_kind",
            .AvroSchema = unionSchema.Flush(),
            .ExpectedSkiffSchema = CreateVariantVarSchema(elements),
        });
    }
    return result;
}

INSTANTIATE_TEST_SUITE_P(
    Union,
    TAcceptedAvroSchemaTest,
    ::testing::ValuesIn(MakeAcceptedUnionCases()),
    GetCaseName);

std::vector<TRejectedAvroSchemaCase> MakeRejectedUnionCases()
{
    auto duplicateTypeError = [] (const std::string& type) {
        return Format("Union element types must be unique: duplicate type %Qv",
            type);
    };

    std::vector<TRejectedAvroSchemaCase> result{
        {
            .CaseName = "non_adjacent_duplicate",
            .AvroSchema = R"([string; long; string])",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing union element at /schema/2",
                duplicateTypeError("string"),
            },
        },
        {
            .CaseName = "two_arrays",
            .AvroSchema = R"([{type = array; items = long}; {type = array; items = string}])",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing union element at /schema/1",
                duplicateTypeError("array"),
            },
        },
        {
            .CaseName = "two_maps",
            .AvroSchema = R"([{type = map; values = long}; {type = map; values = string}])",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing union element at /schema/1",
                duplicateTypeError("map"),
            },
        },
        {
            .CaseName = "bare_and_wrapped_primitive",
            .AvroSchema = R"([long; {type = long}])",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing union element at /schema/1",
                duplicateTypeError("long"),
            },
        },
        {
            .CaseName = "named_type_and_reference_to_it",
            .AvroSchema = R"([{type = enum; name = Suit; symbols = [SPADES]}; Suit])",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing union element at /schema/1",
                duplicateTypeError("Suit"),
            },
        },
        {
            .CaseName = "nested_union",
            .AvroSchema = R"([int; [string; long]])",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing union element at /schema/1",
                "Unions may not immediately contain other unions",
            },
        },
        {
            .CaseName = "unknown_element_type",
            .AvroSchema = R"(["null"; unknown])",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing union element at /schema/1",
                "Error resolving type reference at /schema/1",
                R"(Unknown Avro type "unknown")",
            },
        },
    };
    for (const auto& primitive : PrimitiveTypes) {
        result.push_back({
            .CaseName = Format("two_%v_elements", primitive.CaseName),
            .AvroSchema = Format("[%Qv; %Qv]", primitive.AvroSchema, primitive.AvroSchema),
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing union element at /schema/1",
                duplicateTypeError(primitive.AvroSchema),
            },
        });
    }
    return result;
}

INSTANTIATE_TEST_SUITE_P(
    Union,
    TRejectedAvroSchemaTest,
    ::testing::ValuesIn(MakeRejectedUnionCases()),
    GetCaseName);

////////////////////////////////////////////////////////////////////////////////

struct TNamedTypeKind
{
    std::string Name;
    std::string Attributes;
    TSkiffSchemaPtr ExpectedSkiffSchema;
};

const std::vector<TNamedTypeKind> NamedTypeKinds = {
    {
        .Name = "record",
        .Attributes = "type = record; fields = [{name = field; type = long}]",
        .ExpectedSkiffSchema = CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::VarInt64)->SetName("field"),
        }),
    },
    {
        .Name = "enum",
        .Attributes = "type = enum; symbols = [SPADES; HEARTS]",
        .ExpectedSkiffSchema = CreateExpectedEnumSchema(/*symbolCount*/ 2),
    },
    {
        .Name = "fixed",
        .Attributes = "type = fixed; size = 16",
        .ExpectedSkiffSchema = CreateStringFixedSchema(16),
    },
};

std::vector<TAcceptedAvroSchemaCase> MakeAcceptedNameCases()
{
    struct TNameCase
    {
        const char* Description = nullptr;
        const char* Attributes = nullptr;
        const char* ExpectedFullName = nullptr;
    };

    const TNameCase names[] = {
        {.Description = "dotted_name", .Attributes = R"(name = "org.example.Item")", .ExpectedFullName = "org.example.Item"},
        {.Description = "namespace", .Attributes = R"(name = Item; namespace = "org.example")", .ExpectedFullName = "org.example.Item"},
        {
            .Description = "dotted_name_with_invalid_namespace",
            .Attributes = R"(name = "org.Item"; namespace = "bad-ns")",
            .ExpectedFullName = "org.Item",
        },
        {
            .Description = "dotted_name_with_namespace",
            .Attributes = R"(name = "org.example.Item"; namespace = "ignored.ns")",
            .ExpectedFullName = "org.example.Item",
        },
        {.Description = "empty_namespace", .Attributes = R"(name = Item; namespace = "")", .ExpectedFullName = "Item"},
        {.Description = "underscore_name", .Attributes = R"(name = "_")", .ExpectedFullName = "_"},
        {
            .Description = "namespace_parts_starting_with_underscore",
            .Attributes = R"(name = Item; namespace = "_x._y")",
            .ExpectedFullName = "_x._y.Item",
        },
    };

    std::vector<TAcceptedAvroSchemaCase> result;
    for (const auto& kind : NamedTypeKinds) {
        auto expectedRecord = CreateTupleSchema({
            kind.ExpectedSkiffSchema->Clone()->SetName("first"),
            kind.ExpectedSkiffSchema->Clone()->SetName("second"),
        });
        for (const auto& [description, attributes, expectedFullName] : names) {
            result.push_back({
                .CaseName = Format("%v_%v", kind.Name, description),
                .AvroSchema = Format(R"({
                    type = record;
                    name = Outer;
                    fields = [
                        {name = first; type = {%v; %v}};
                        {name = second; type = %Qv};
                    ];
                })",
                    kind.Attributes,
                    attributes,
                    expectedFullName),
                .ExpectedSkiffSchema = expectedRecord,
            });
        }

        result.push_back({
            .CaseName = Format("%v_inherits_namespace_when_namespace_is_entity", kind.Name),
            .AvroSchema = Format(R"({
                type = record;
                name = Outer;
                namespace = "org.example";
                fields = [
                    {name = first; type = {%v; name = Item; namespace = #}};
                    {name = second; type = "org.example.Item"};
                ];
            })",
                kind.Attributes),
            .ExpectedSkiffSchema = expectedRecord,
        });
        result.push_back({
            .CaseName = Format("%v_names_differing_in_case", kind.Name),
            .AvroSchema = Format(R"({
                type = record;
                name = Outer;
                fields = [
                    {name = first; type = {%v; name = Item}};
                    {name = second; type = {%v; name = item}};
                ];
            })",
                kind.Attributes,
                kind.Attributes),
            .ExpectedSkiffSchema = expectedRecord,
        });

        for (const auto& typeName : NamedTypeKinds) {
            result.push_back({
                .CaseName = Format("%v_named_%v", kind.Name, typeName.Name),
                .AvroSchema = Format("{%v; name = %v}", kind.Attributes, typeName.Name),
                .ExpectedSkiffSchema = kind.ExpectedSkiffSchema,
            });
            result.push_back({
                .CaseName = Format("reference_to_%v_named_%v", kind.Name, typeName.Name),
                .AvroSchema = Format(R"({
                    type = record;
                    name = Outer;
                    fields = [
                        {name = first; type = {%v; name = %v}};
                        {name = second; type = %v};
                    ];
                })",
                    kind.Attributes,
                    typeName.Name,
                    typeName.Name),
                .ExpectedSkiffSchema = expectedRecord,
            });
        }
    }
    return result;
}

INSTANTIATE_TEST_SUITE_P(
    Name,
    TAcceptedAvroSchemaTest,
    ::testing::ValuesIn(MakeAcceptedNameCases()),
    GetCaseName);

std::vector<TRejectedAvroSchemaCase> MakeRejectedNameCases()
{
    struct TInvalidName
    {
        std::string Description;
        std::string Yson;
        std::string TypeError;
        std::string FieldError;
    };

    const TInvalidName invalidNames[] = {
        {
            .Description = "starting_with_digit", .Yson = R"("1st")",
            .TypeError = R"(Invalid type name "1st" at byte offset 0: expected [A-Za-z_], got "1")",
            .FieldError = R"(Invalid field name "1st" at byte offset 0: expected [A-Za-z_], got "1")",
        },
        {
            .Description = "with_dash", .Yson = R"("my-type")",
            .TypeError = R"(Invalid type name "my-type" at byte offset 2: expected [A-Za-z0-9_], got "-")",
            .FieldError = R"(Invalid field name "my-type" at byte offset 2: expected [A-Za-z0-9_], got "-")",
        },
        {
            .Description = "with_space", .Yson = R"("my type")",
            .TypeError = R"(Invalid type name "my type" at byte offset 2: expected [A-Za-z0-9_], got " ")",
            .FieldError = R"(Invalid field name "my type" at byte offset 2: expected [A-Za-z0-9_], got " ")",
        },
        {
            .Description = "that_is_empty", .Yson = R"("")",
            .TypeError = R"(Invalid type name "": expected a nonempty name)",
            .FieldError = R"(Invalid field name "": expected a nonempty name)",
        },
        {
            .Description = "with_non_ascii_character", .Yson = R"("Ż")",
            .TypeError = R"(Invalid type name "\xc5\xbb" at byte offset 0: expected [A-Za-z_], got "\xc5")",
            .FieldError = R"(Invalid field name "\xc5\xbb" at byte offset 0: expected [A-Za-z_], got "\xc5")",
        },
        {
            .Description = "with_leading_dot", .Yson = R"(".a")",
            .TypeError = R"(Invalid type name ".a": empty name component at byte offset 0)",
            .FieldError = R"(Invalid field name ".a" at byte offset 0: expected [A-Za-z_], got ".")",
        },
        {
            .Description = "with_trailing_dot", .Yson = R"("a.")",
            .TypeError = R"(Invalid type name "a.": empty name component at byte offset 2)",
            .FieldError = R"(Invalid field name "a." at byte offset 1: expected [A-Za-z0-9_], got ".")",
        },
        {
            .Description = "with_repeated_dot", .Yson = R"("o..a")",
            .TypeError = R"(Invalid type name "o..a": empty name component at byte offset 2)",
            .FieldError = R"(Invalid field name "o..a" at byte offset 1: expected [A-Za-z0-9_], got ".")",
        },
        {
            .Description = "with_digit_after_dot", .Yson = R"("org.9Item")",
            .TypeError = R"(Invalid type name "org.9Item" at byte offset 4: expected [A-Za-z_], got "9")",
            .FieldError = R"(Invalid field name "org.9Item" at byte offset 3: expected [A-Za-z0-9_], got ".")",
        },
    };

    struct TInvalidNamespace
    {
        std::string Description;
        std::string Value;
        std::string Error;
    };

    const TInvalidNamespace invalidNamespaces[] = {
        {
            .Description = "with_dash",
            .Value = "bad-ns",
            .Error = R"(Invalid namespace "bad-ns" at byte offset 3: expected [A-Za-z0-9_], got "-")",
        },
        {
            .Description = "with_leading_dot",
            .Value = ".a",
            .Error = R"(Invalid namespace ".a": empty name component at byte offset 0)",
        },
        {
            .Description = "with_trailing_dot",
            .Value = "a.",
            .Error = R"(Invalid namespace "a.": empty name component at byte offset 2)",
        },
        {
            .Description = "with_repeated_dot",
            .Value = "o..a",
            .Error = R"(Invalid namespace "o..a": empty name component at byte offset 2)",
        },
    };

    struct TNonStringName
    {
        std::string Description;
        std::string Yson;
        std::string NodeType;
    };
    const TNonStringName nonStringNames[] = {
        {.Description = "that_is_a_list", .Yson = "[first; second]", .NodeType = "list"},
        {.Description = "that_is_an_integer", .Yson = "3", .NodeType = "int64"},
    };

    std::vector<TRejectedAvroSchemaCase> result{
        {
            .CaseName = "field_name_with_dot",
            .AvroSchema = R"({
                type = record;
                name = Record;
                fields = [{name = "X.Y"; type = long}]
            })",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/0",
                R"(Invalid field name "X.Y" at byte offset 1: expected [A-Za-z0-9_], got ".")",
            },
        },
    };
    for (const auto& kind : NamedTypeKinds) {
        auto declarationError = [&] (const TStringBuf name) {
            return Format("Error declaring type %Qv of kind %Qv at /schema", name, kind.Name);
        };
        result.push_back({
            .CaseName = Format("%v_without_name", kind.Name),
            .AvroSchema = Format("{%v}", kind.Attributes),
            .ExpectedErrorMessages = {RegistryError, "Missing required parameter /schema/name"},
        });
        for (const auto& name : invalidNamespaces) {
            result.push_back({
                .CaseName = Format("%v_namespace_%v", kind.Name, name.Description),
                .AvroSchema = Format("{%v; name = Name; namespace = %Qv}",
                    kind.Attributes,
                    name.Value),
                .ExpectedErrorMessages = {RegistryError, declarationError("Name"), name.Error},
            });
        }
        for (const auto& name : invalidNames) {
            auto typeName = ConvertTo<std::string>(TYsonStringBuf(name.Yson));
            result.push_back({
                .CaseName = Format("%v_name_%v", kind.Name, name.Description),
                .AvroSchema = Format("{%v; name = %v}", kind.Attributes, name.Yson),
                .ExpectedErrorMessages = {
                    RegistryError,
                    declarationError(typeName),
                    name.TypeError,
                },
            });
        }
        for (const auto& [description, yson, nodeType] : nonStringNames) {
            result.push_back({
                .CaseName = Format("%v_name_%v", kind.Name, description),
                .AvroSchema = Format("{%v; name = %v}", kind.Attributes, yson),
                .ExpectedErrorMessages = {
                    RegistryError,
                    "Error reading parameter /schema/name",
                    Format(R"(Node /schema/name has invalid type: expected "string", actual %Qv)",
                        nodeType),
                },
            });
        }
        for (const auto& primitive : PrimitiveTypes) {
            result.push_back({
                .CaseName = Format("%v_named_%v", kind.Name, primitive.CaseName),
                .AvroSchema = Format("{%v; name = %Qv}", kind.Attributes, primitive.AvroSchema),
                .ExpectedErrorMessages = {
                    RegistryError,
                    declarationError(primitive.AvroSchema),
                    Format("Cannot declare type %Qv: %Qv is a reserved primitive type name",
                        primitive.AvroSchema,
                        primitive.AvroSchema),
                },
            });
            result.push_back({
                .CaseName = Format("%v_named_%v_in_namespace", kind.Name, primitive.CaseName),
                .AvroSchema = Format("{%v; name = %Qv}",
                    kind.Attributes,
                    "ns." + primitive.AvroSchema),
                .ExpectedErrorMessages = {
                    RegistryError,
                    declarationError("ns." + primitive.AvroSchema),
                    Format("Cannot declare type %Qv: %Qv is a reserved primitive type name",
                        "ns." + primitive.AvroSchema,
                        primitive.AvroSchema),
                },
            });
        }
    }
    for (const auto& name : invalidNames) {
        result.push_back({
            .CaseName = Format("field_name_%v", name.Description),
            .AvroSchema = Format(
                "{type = record; name = Record; fields = [{name = %v; type = long}]}",
                name.Yson),
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/0",
                name.FieldError,
            },
        });
    }
    for (const auto& [description, yson, nodeType] : nonStringNames) {
        result.push_back({
            .CaseName = Format("field_name_%v", description),
            .AvroSchema = Format(
                "{type = record; name = Record; fields = [{name = %v; type = long}]}",
                yson),
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/0",
                "Error reading parameter /schema/fields/0/name",
                Format("Node /schema/fields/0/name has invalid type: "
                    R"(expected "string", actual %Qv)",
                    nodeType),
            },
        });
    }
    return result;
}

INSTANTIATE_TEST_SUITE_P(
    Name,
    TRejectedAvroSchemaTest,
    ::testing::ValuesIn(MakeRejectedNameCases()),
    GetCaseName);

////////////////////////////////////////////////////////////////////////////////

std::vector<TAcceptedAvroSchemaCase> MakeAcceptedReferenceCases()
{
    auto hashFields = CreateTupleSchema({
        CreateStringFixedSchema(16)->SetName("first"),
        CreateStringFixedSchema(16)->SetName("second"),
    });
    std::vector<TAcceptedAvroSchemaCase> result{
        {
            .CaseName = "type_defined_in_earlier_field_referenced_from_union",
            .AvroSchema = R"({
                type = record;
                name = Outer;
                fields = [
                    {name = first; type = {type = enum; name = Suit; symbols = [SPADES; HEARTS]}};
                    {name = second; type = ["null"; Suit]};
                ];
            })",
            .ExpectedSkiffSchema = CreateTupleSchema({
                CreateExpectedEnumSchema(/*symbolCount*/ 2)->SetName("first"),
                CreateVariantVarSchema({
                    CreateSimpleTypeSchema(EWireType::Nothing),
                    CreateExpectedEnumSchema(/*symbolCount*/ 2),
                })->SetName("second"),
            }),
        },
        {
            .CaseName = "short_reference_within_namespace",
            .AvroSchema = R"({
                type = record;
                name = Outer;
                namespace = ns;
                fields = [
                    {name = first; type = {type = fixed; name = Hash; size = 16}};
                    {name = second; type = Hash};
                ];
            })",
            .ExpectedSkiffSchema = hashFields,
        },
        {
            .CaseName = "full_reference_to_type_with_inherited_namespace",
            .AvroSchema = R"({
                type = record;
                name = Outer;
                namespace = ns;
                fields = [
                    {name = first; type = {type = fixed; name = Hash; size = 16}};
                    {name = second; type = "ns.Hash"};
                ];
            })",
            .ExpectedSkiffSchema = hashFields,
        },
        {
            .CaseName = "full_reference_to_type_with_namespace_of_dotted_outer_name",
            .AvroSchema = R"({
                type = record;
                name = "ns.Outer";
                fields = [
                    {name = first; type = {type = fixed; name = Hash; size = 16}};
                    {name = second; type = "ns.Hash"};
                ];
            })",
            .ExpectedSkiffSchema = hashFields,
        },
        {
            .CaseName = "full_reference_to_type_with_dotted_name",
            .AvroSchema = R"({
                type = record;
                name = Outer;
                namespace = ns1;
                fields = [
                    {name = first; type = {type = fixed; name = "ns2.Hash"; size = 16}};
                    {name = second; type = "ns2.Hash"};
                ];
            })",
            .ExpectedSkiffSchema = hashFields,
        },
        {
            .CaseName = "full_reference_to_type_with_own_namespace",
            .AvroSchema = R"({
                type = record;
                name = Outer;
                namespace = ns1;
                fields = [
                    {name = first; type = {type = fixed; name = Hash; namespace = ns2; size = 16}};
                    {name = second; type = "ns2.Hash"};
                ];
            })",
            .ExpectedSkiffSchema = hashFields,
        },
        {
            .CaseName = "same_name_in_two_namespaces",
            .AvroSchema = R"({
                type = record;
                name = Outer;
                fields = [
                    {name = first; type = {type = fixed; name = Hash; namespace = ns1; size = 1}};
                    {name = second; type = {type = fixed; name = Hash; namespace = ns2; size = 2}};
                ];
            })",
            .ExpectedSkiffSchema = CreateTupleSchema({
                CreateStringFixedSchema(1)->SetName("first"),
                CreateStringFixedSchema(2)->SetName("second"),
            }),
        },
        {
            .CaseName = "same_name_in_two_namespaces_in_union",
            .AvroSchema = R"([
                {type = fixed; name = Hash; namespace = ns1; size = 1};
                {type = fixed; name = Hash; namespace = ns2; size = 2};
            ])",
            .ExpectedSkiffSchema = CreateVariantVarSchema({
                CreateStringFixedSchema(1),
                CreateStringFixedSchema(2),
            }),
        },
        {
            .CaseName = "same_name_under_two_enclosing_namespaces",
            .AvroSchema = R"({
                type = record;
                name = "ns1.Outer";
                fields = [
                    {
                        name = first;
                        type = {
                            type = record;
                            name = "ns2.Inner";
                            fields = [{
                                name = value;
                                type = {type = fixed; name = Hash; size = 1}
                            }];
                        };
                    };
                    {name = second; type = {type = fixed; name = Hash; size = 2}};
                ];
            })",
            .ExpectedSkiffSchema = CreateTupleSchema({
                CreateTupleSchema({CreateStringFixedSchema(1)->SetName("value")})
                    ->SetName("first"),
                CreateStringFixedSchema(2)->SetName("second"),
            }),
        },
        {
            .CaseName = "short_reference_after_sibling_with_own_namespace",
            .AvroSchema = R"({
                type = record;
                name = Outer;
                namespace = ns1;
                fields = [
                    {name = first; type = {type = fixed; name = Hash; size = 16}};
                    {
                        name = second;
                        type = {type = fixed; name = Other; namespace = ns2; size = 16}
                    };
                    {name = third; type = Hash};
                ];
            })",
            .ExpectedSkiffSchema = CreateTupleSchema({
                CreateStringFixedSchema(16)->SetName("first"),
                CreateStringFixedSchema(16)->SetName("second"),
                CreateStringFixedSchema(16)->SetName("third"),
            }),
        },
        {
            .CaseName = "nested_empty_namespace_resets_to_null",
            .AvroSchema = R"(
                {
                    type = record;
                    name = Outer;
                    namespace = ns;
                    fields = [
                        {name = first; type = {type = fixed; name = Hash; size = 1}};
                        {
                            name = second;
                            type = {
                                type = record;
                                name = Inner;
                                namespace = "";
                                fields = [
                                    {
                                        name = definition;
                                        type = {type = fixed; name = Hash; size = 2}
                                    };
                                    {name = reference; type = Hash};
                                ];
                            };
                        };
                        {name = third; type = Hash};
                    ];
                }
            )",
            .ExpectedSkiffSchema = CreateTupleSchema({
                CreateStringFixedSchema(1)->SetName("first"),
                CreateTupleSchema({
                    CreateStringFixedSchema(2)->SetName("definition"),
                    CreateStringFixedSchema(2)->SetName("reference"),
                })->SetName("second"),
                CreateStringFixedSchema(1)->SetName("third"),
            }),
        },
        {
            .CaseName = "dotted_name_overrides_namespace_for_nested_types",
            .AvroSchema = R"(
                {
                    type = record;
                    name = "ns.Outer";
                    namespace = ignored;
                    fields = [
                        {name = first; type = {type = fixed; name = Hash; size = 16}};
                        {name = second; type = "ns.Hash"};
                    ];
                }
            )",
            .ExpectedSkiffSchema = hashFields,
        },
    };

    const TAcceptedAvroSchemaCase hash{
        .CaseName = "fixed",
        .AvroSchema = "{type = fixed; name = Hash; size = 16}",
        .ExpectedSkiffSchema = CreateStringFixedSchema(16),
    };
    const std::pair<std::string, TAcceptedAvroSchemaCase> definitions[] = {
        {"earlier_field", hash},
        {"union_element", MakeNullFirstUnion(hash)},
        {"array_items", MakeArray(hash)},
        {"map_values", MakeMap(hash)},
    };
    for (const auto& [location, definition] : definitions) {
        result.push_back({
            .CaseName = Format("type_defined_in_%v", location),
            .AvroSchema = Format(
                "{type = record; name = Outer; fields = "
                "[{name = first; type = %v}; {name = second; type = Hash}]}",
                definition.AvroSchema),
            .ExpectedSkiffSchema = CreateTupleSchema({
                definition.ExpectedSkiffSchema->Clone()->SetName("first"),
                hash.ExpectedSkiffSchema->Clone()->SetName("second"),
            }),
        });
    }
    return result;
}

INSTANTIATE_TEST_SUITE_P(
    Reference,
    TAcceptedAvroSchemaTest,
    ::testing::ValuesIn(MakeAcceptedReferenceCases()),
    GetCaseName);

std::vector<TRejectedAvroSchemaCase> MakeRejectedReferenceCases()
{
    return {
        {
            .CaseName = "invalid_qualified_reference",
            .AvroSchema = R"("org.9Item")",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error resolving type reference at /schema",
                R"(Invalid type reference "org.9Item" at byte offset 4: )"
                R"(expected [A-Za-z_], got "9")",
            },
        },
        {
            .CaseName = "object_wrapped_reference_to_declared_type",
            .AvroSchema = R"({
                type = record;
                name = Row;
                fields = [
                    {name = first; type = {type = fixed; name = Hash; size = 4}};
                    {name = second; type = {type = Hash}};
                ];
            })",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/1",
                R"(Invalid type "Hash" at /schema/fields/1/type/type: )"
                "expected a primitive or complex type keyword; "
                R"(use the string "Hash" for a named type reference)",
            },
        },
        {
            .CaseName = "recursive_record",
            .AvroSchema = R"({
                type = record;
                name = "ns.Node";
                fields = [{name = next; type = ["null"; Node]}]
            })",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/0",
                "Error parsing union element at /schema/fields/0/type/1",
                "Error resolving type reference at /schema/fields/0/type/1",
                R"(Cannot convert recursive Avro type "ns.Node" to Skiff)",
            },
        },
        {
            .CaseName = "undefined_type",
            .AvroSchema = R"({
                type = record;
                name = Outer;
                fields = [{name = field; type = Missing}]
            })",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/0",
                "Error resolving type reference at /schema/fields/0/type",
                R"(Unknown Avro type "Missing")",
            },
        },
        {
            .CaseName = "short_reference_to_type_in_another_namespace",
            .AvroSchema = R"({
                type = record;
                name = Outer;
                namespace = ns1;
                fields = [
                    {name = first; type = {type = fixed; name = Hash; namespace = ns2; size = 16}};
                    {name = second; type = Hash};
                ];
            })",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/1",
                "Error resolving type reference at /schema/fields/1/type",
                R"(Unknown Avro type "ns1.Hash")",
            },
        },
        {
            .CaseName = "type_redefined_with_another_size",
            .AvroSchema = R"({
                type = record;
                name = Outer;
                fields = [
                    {name = first; type = {type = fixed; name = Hash; size = 1}};
                    {name = second; type = {type = fixed; name = Hash; size = 2}};
                ];
            })",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/1",
                R"(Error declaring type "Hash" of kind "fixed" at /schema/fields/1/type)",
                R"(Avro type "Hash" is already defined)",
            },
        },
        {
            .CaseName = "type_redefined_through_dotted_name",
            .AvroSchema = R"({
                type = record;
                name = Outer;
                fields = [
                    {name = first; type = {type = fixed; name = "ns.Hash"; size = 1}};
                    {name = second; type = {type = fixed; name = Hash; namespace = ns; size = 2}};
                ];
            })",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/1",
                R"(Error declaring type "Hash" of kind "fixed" at /schema/fields/1/type)",
                R"(Avro type "ns.Hash" is already defined)",
            },
        },
        {
            .CaseName = "type_redefined_with_another_kind",
            .AvroSchema = R"({
                type = record;
                name = Outer;
                fields = [
                    {name = first; type = {type = fixed; name = Hash; size = 16}};
                    {name = second; type = {type = enum; name = Hash; symbols = [SPADES]}};
                ];
            })",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/1",
                R"(Error declaring type "Hash" of kind "enum" at /schema/fields/1/type)",
                R"(Avro type "Hash" is already defined)",
            },
        },
        {
            .CaseName = "nested_record_named_as_enclosing_record",
            .AvroSchema = R"({
                type = record;
                name = Outer;
                fields = [
                    {
                        name = first;
                        type = {
                            type = record;
                            name = Outer;
                            fields = [{name = value; type = int}]
                        };
                    };
                ];
            })",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/0",
                R"(Error declaring type "Outer" of kind "record" at /schema/fields/0/type)",
                R"(Avro type "Outer" is already defined)",
            },
        },
        {
            .CaseName = "forward_reference",
            .AvroSchema = R"(
                {
                    type = record;
                    name = Outer;
                    fields = [
                        {name = first; type = Hash};
                        {name = second; type = {type = fixed; name = Hash; size = 16}};
                    ];
                }
            )",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/0",
                "Error resolving type reference at /schema/fields/0/type",
                R"(Unknown Avro type "Hash")",
            },
        },
        {
            .CaseName = "identical_type_redefinition",
            .AvroSchema = R"(
                {
                    type = record;
                    name = Outer;
                    fields = [
                        {name = first; type = {type = fixed; name = Hash; size = 16}};
                        {name = second; type = {type = fixed; name = Hash; size = 16}};
                    ];
                }
            )",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/1",
                R"(Error declaring type "Hash" of kind "fixed" at /schema/fields/1/type)",
                R"(Avro type "Hash" is already defined)",
            },
        },
        {
            .CaseName = "short_reference_to_null_namespace_from_another_namespace",
            .AvroSchema = R"(
                {
                    type = record;
                    name = Outer;
                    namespace = ns;
                    fields = [
                        {
                            name = first;
                            type = {type = fixed; name = Hash; namespace = ""; size = 16}
                        };
                        {name = second; type = Hash};
                    ];
                }
            )",
            .ExpectedErrorMessages = {
                RegistryError,
                "Error parsing record field at /schema/fields/1",
                "Error resolving type reference at /schema/fields/1/type",
                R"(Unknown Avro type "ns.Hash")",
            },
        },
    };
}

INSTANTIATE_TEST_SUITE_P(
    Reference,
    TRejectedAvroSchemaTest,
    ::testing::ValuesIn(MakeRejectedReferenceCases()),
    GetCaseName);

////////////////////////////////////////////////////////////////////////////////

const TAcceptedAvroSchemaCase AttributeCases[] = {
    {
        .CaseName = "unknown_primitive_attribute",
        .AvroSchema = R"({type = string; custom = abc})",
        .ExpectedSkiffSchema = CreateSimpleTypeSchema(EWireType::Utf8Var),
    },
    {
        .CaseName = "unknown_record_attribute",
        .AvroSchema = R"({
            type = record;
            name = Record;
            fields = [{name = field; type = long}];
            custom = abc
        })",
        .ExpectedSkiffSchema = CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::VarInt64)->SetName("field"),
        }),
    },
    {
        .CaseName = "unknown_field_attribute",
        .AvroSchema = R"({
            type = record;
            name = Record;
            fields = [{name = field; type = long; custom = abc}]
        })",
        .ExpectedSkiffSchema = CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::VarInt64)->SetName("field"),
        }),
    },
    {
        .CaseName = "unknown_enum_attribute",
        .AvroSchema = R"({type = enum; name = Suit; symbols = [SPADES; HEARTS]; custom = abc})",
        .ExpectedSkiffSchema = CreateExpectedEnumSchema(/*symbolCount*/ 2),
    },
    {
        .CaseName = "unknown_fixed_attribute",
        .AvroSchema = R"({type = fixed; name = Hash; size = 16; custom = abc})",
        .ExpectedSkiffSchema = CreateStringFixedSchema(16),
    },
    {
        .CaseName = "unknown_array_attribute",
        .AvroSchema = R"({type = array; items = long; custom = abc})",
        .ExpectedSkiffSchema = CreateRepeatedBlockVarSchema(
            CreateSimpleTypeSchema(EWireType::VarInt64)),
    },
    {
        .CaseName = "unknown_map_attribute",
        .AvroSchema = R"({type = map; values = long; custom = abc})",
        .ExpectedSkiffSchema = CreateRepeatedBlockVarSchema(CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::Utf8Var),
            CreateSimpleTypeSchema(EWireType::VarInt64),
        })),
    },
};

INSTANTIATE_TEST_SUITE_P(
    Attribute,
    TAcceptedAvroSchemaTest,
    ::testing::ValuesIn(AttributeCases),
    GetCaseName);

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT
