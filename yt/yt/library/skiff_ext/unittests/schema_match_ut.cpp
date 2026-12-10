#include "ut_helpers.h"

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/library/skiff_ext/schema_match.h>

#include <yt/yt/client/table_client/public.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>

#include <library/cpp/skiff/skiff_schema.h>

#include <library/cpp/yt/string/format.h>

namespace NYT {
namespace {

using namespace NSkiff;
using namespace NSkiffExt;
using namespace NTableClient;
using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

TEST(TSkiffSchemaParseTest, AllowedTypes)
{
    EXPECT_EQ(
        "{uint64,}",

        ConvertToSkiffSchemaShortDebugString(
            BuildYsonNodeFluently()
                .BeginMap()
                    .Item("table_skiff_schemas")
                    .BeginList()
                        .Item()
                        .BeginMap()
                            .Item("wire_type")
                            .Value("uint64")
                        .EndMap()
                    .EndList()
                .EndMap()));

    EXPECT_EQ(
        "{string32,}",

        ConvertToSkiffSchemaShortDebugString(
            BuildYsonNodeFluently()
                .BeginMap()
                    .Item("table_skiff_schemas")
                    .BeginList()
                        .Item()
                        .BeginMap()
                            .Item("wire_type")
                            .Value("string32")
                        .EndMap()
                    .EndList()
                .EndMap()));

    EXPECT_EQ(
        "{string_fixed(16),}",

        ConvertToSkiffSchemaShortDebugString(
            BuildYsonNodeFluently()
                .BeginMap()
                    .Item("table_skiff_schemas")
                    .BeginList()
                        .Item()
                        .BeginMap()
                            .Item("wire_type")
                            .Value("string_fixed")
                            .Item("size")
                            .Value(16)
                        .EndMap()
                    .EndList()
                .EndMap()));

    EXPECT_EQ(
        "{variant8<string32;int64;>,}",

        ConvertToSkiffSchemaShortDebugString(
            BuildYsonNodeFluently()
                .BeginMap()
                    .Item("table_skiff_schemas")
                    .BeginList()
                    .Item()
                        .BeginMap()
                            .Item("wire_type")
                            .Value("variant8")
                            .Item("children")
                            .BeginList()
                                .Item()
                                .BeginMap()
                                    .Item("wire_type")
                                    .Value("string32")
                                .EndMap()
                                .Item()
                                .BeginMap()
                                    .Item("wire_type")
                                    .Value("int64")
                                .EndMap()
                            .EndList()
                        .EndMap()
                    .EndList()
                .EndMap()));

    EXPECT_EQ(
        "{variant8<int64;string32;>,}",

        ConvertToSkiffSchemaShortDebugString(
            BuildYsonNodeFluently()
                .BeginMap()
                    .Item("skiff_schema_registry")
                    .BeginMap()
                        .Item("item1")
                        .BeginMap()
                            .Item("wire_type")
                            .Value("int64")
                        .EndMap()
                        .Item("item2")
                        .BeginMap()
                            .Item("wire_type")
                            .Value("string32")
                        .EndMap()
                    .EndMap()
                    .Item("table_skiff_schemas")
                    .BeginList()
                    .Item()
                        .BeginMap()
                            .Item("wire_type")
                            .Value("variant8")
                            .Item("children")
                            .BeginList()
                                .Item().Value("$item1")
                                .Item().Value("$item2")
                            .EndList()
                        .EndMap()
                    .EndList()
                .EndMap()));
}

TEST(TSkiffSchemaParseTest, RecursiveTypesAreDisallowed)
{
    try {
        ConvertToSkiffSchemaShortDebugString(
            BuildYsonNodeFluently()
                .BeginMap()
                    .Item("skiff_schema_registry")
                    .BeginMap()
                        .Item("item1")
                        .BeginMap()
                            .Item("wire_type")
                            .Value("variant8")
                            .Item("children")
                            .BeginList()
                                .Item().Value("$item1")
                            .EndList()
                        .EndMap()
                    .EndMap()
                    .Item("table_skiff_schemas")
                    .BeginList()
                        .Item().Value("$item1")
                    .EndList()
                .EndMap());
        ADD_FAILURE();
    } catch (const std::exception& e) {
        EXPECT_THAT(e.what(), testing::HasSubstr("recursive types are forbidden"));
    }
}

TEST(TSkiffSchemaParseTest, StringFixedWithoutSizeIsDisallowed)
{
    EXPECT_THROW_WITH_SUBSTRING(
        ConvertToSkiffSchemaShortDebugString(ConvertToNode(TYsonStringBuf(
            "{table_skiff_schemas=[{wire_type=string_fixed}]}"))),
        "Wire type \"string_fixed\" must have a \"size\" key");
}

TEST(TSkiffSchemaParseTest, StringFixedWithSizeOutOfRangeIsDisallowed)
{
    EXPECT_THROW_WITH_SUBSTRING(
        ConvertToSkiffSchemaShortDebugString(ConvertToNode(TYsonStringBuf(
            "{table_skiff_schemas=[{wire_type=string_fixed; size=-1}]}"))),
        "\"string_fixed\" size -1 is out of range");
}

TEST(TSkiffSchemaParseTest, ComplexWireTypeWithoutChildrenIsDisallowed)
{
    EXPECT_THROW_WITH_SUBSTRING(
        ConvertToSkiffSchemaShortDebugString(ConvertToNode(TYsonStringBuf(
            "{table_skiff_schemas=[{wire_type=tuple}]}"))),
        "Complex wire type \"tuple\" must have a \"children\" key");
}

TEST(TSkiffSchemaParseTest, RepeatedBlockVarRequiresExactlyOneChild)
{
    for (const auto* children : {"[]", "[{wire_type=int64}; {wire_type=boolean}]"}) {
        SCOPED_TRACE(children);
        auto yson = Format("{table_skiff_schemas=[{wire_type=repeated_block_var; children=%v}]}",
            children);
        auto format = ConvertToNode(TYsonStringBuf(yson));
        EXPECT_THROW_WITH_SUBSTRING(
            ConvertToSkiffSchemaShortDebugString(format),
            "Wire type \"repeated_block_var\" must have exactly one child");
    }
}

TEST(TSkiffSchemaParseTest, DuplicateRegistryNamesAreRejectedEvenWhenUnused)
{
    auto format = ConvertToNode(TYsonStringBuf(R"({
        skiff_schema_registry = {Row = {wire_type = boolean}};
        avro_schema_registry = {Row = boolean};
        table_skiff_schemas = [];
    })"));
    EXPECT_THROW_WITH_SUBSTRING(
        ConvertToSkiffSchemaShortDebugString(format),
        "Schema \"Row\" is defined in both schema registries");
}

TEST(TSkiffSchemaParseTest, InvalidTableSchemaTypeReportsEntryPath)
{
    auto format = ConvertToNode(TYsonStringBuf("{table_skiff_schemas=[{wire_type=int64}; 42]}"));
    EXPECT_THROW_WITH_SUBSTRING(
        ConvertToSkiffSchemaShortDebugString(format),
        R"(Invalid schema entry at /table_skiff_schemas/1: )"
        R"(expected "map" or "string", got "int64")");
}

TEST(TSkiffSchemaParseTest, SkiffSchemaCannotReferenceAvroType)
{
    auto format = ConvertToNode(TYsonStringBuf(R"({
        skiff_schema_registry = {Row = {wire_type = tuple; children = ["$Item"]}};
        avro_schema_registry = {Item = {type = fixed; name = Item; size = 4}};
        table_skiff_schemas = ["$Item"];
    })"));
    ASSERT_EQ("{string_fixed(4),}", ConvertToSkiffSchemaShortDebugString(format));

    auto tableSchemas = format->AsMap()->GetChildOrThrow("table_skiff_schemas")->AsList();
    tableSchemas->AddChild(ConvertToNode("$Row"));
    EXPECT_THROW_WITH_SUBSTRING(
        ConvertToSkiffSchemaShortDebugString(format),
        R"(Cannot resolve type reference "Item")");
}

TEST(TSkiffSchemaParseTest, AvroSchemaCannotReferenceSkiffType)
{
    auto format = ConvertToNode(TYsonStringBuf(R"({
        skiff_schema_registry = {Item = {wire_type = int64}};
        avro_schema_registry = {Rows = {type = array; items = Item}};
        table_skiff_schemas = ["$Item"; "$Rows"];
    })"));
    EXPECT_THROW_WITH_SUBSTRING(
        ConvertToSkiffSchemaShortDebugString(format),
        R"(Unknown Avro type "Item")");
}

TEST(TSkiffSchemaParseTest, AvroSchemaCannotReferenceTypeFromAnotherAvroSchema)
{
    auto format = ConvertToNode(TYsonStringBuf(R"({
        avro_schema_registry = {
            Item = {type = fixed; name = Item; size = 4};
            Rows = {type = array; items = Item};
        };
        table_skiff_schemas = ["$Item"; "$Rows"];
    })"));
    EXPECT_THROW_WITH_SUBSTRING(
        ConvertToSkiffSchemaShortDebugString(format),
        R"(Unknown Avro type "Item")");
}

TEST(TSkiffSchemaParseTest, ReferenceWithoutPrefixIsRejected)
{
    EXPECT_THROW_WITH_SUBSTRING(
        ConvertToSkiffSchemaShortDebugString(ConvertToNode(TYsonStringBuf(
            "{table_skiff_schemas=[schema1]}"))),
        R"(Invalid reference "schema1", reference must start with "$")");
}

TEST(TSkiffSchemaParseTest, ReferenceWithoutRegistryIsRejected)
{
    EXPECT_THROW_WITH_SUBSTRING(
        ConvertToSkiffSchemaShortDebugString(ConvertToNode(TYsonStringBuf(
            R"({table_skiff_schemas=["$schema1"]})"))),
        R"(Cannot resolve type reference "schema1", because neither )"
        R"("skiff_schema_registry" nor "avro_schema_registry" was provided)");

    EXPECT_THROW_WITH_SUBSTRING(
        ConvertToSkiffSchemaShortDebugString(ConvertToNode(TYsonStringBuf(
            R"({table_skiff_schemas=[{wire_type=variant8; children=["$item1"]}]})"))),
        R"(Cannot resolve type reference "item1", because )"
        R"("skiff_schema_registry" is not provided)");
}

////////////////////////////////////////////////////////////////////////////////

TEST(TSkiffSchemaDescriptionTest, DescriptionDerivation)
{
    auto schema = CreateTupleSchema({
        CreateSimpleTypeSchema(EWireType::Uint64)->SetName("Foo"),
        CreateVariant8Schema({
            CreateSimpleTypeSchema(EWireType::Nothing),
            CreateSimpleTypeSchema(EWireType::Uint64),
        })->SetName("Bar"),
    });

    auto tableDescriptionList = CreateTableDescriptionList({schema}, RangeIndexColumnName, RowIndexColumnName);
    EXPECT_EQ(std::ssize(tableDescriptionList), 1);
    EXPECT_EQ(tableDescriptionList[0].HasOtherColumns, false);
    EXPECT_EQ(tableDescriptionList[0].SparseFieldDescriptionList.empty(), true);

    auto denseFieldDescriptionList = tableDescriptionList[0].DenseFieldDescriptionList;
    EXPECT_EQ(std::ssize(denseFieldDescriptionList), 2);

    EXPECT_EQ(denseFieldDescriptionList[0].Name(), "Foo");
    EXPECT_EQ(denseFieldDescriptionList[0].Schema()->GetWireType(), EWireType::Uint64);
}

TEST(TSkiffSchemaDescriptionTest, StripOptional)
{
    auto nothingSchema = CreateSimpleTypeSchema(EWireType::Nothing);
    auto uint64Schema = CreateSimpleTypeSchema(EWireType::Uint64);

    auto expectNotOptional = [] (const TSkiffSchemaPtr& schema) {
        auto [strippedSchema, optionalKind] = StripOptional(schema);
        EXPECT_EQ(strippedSchema, schema);
        EXPECT_EQ(optionalKind, EOptionalKind::None);
    };
    expectNotOptional(uint64Schema);
    expectNotOptional(CreateVariant8Schema({uint64Schema, nothingSchema}));
    expectNotOptional(CreateVariant8Schema({nothingSchema, uint64Schema, uint64Schema}));
    expectNotOptional(CreateVariant16Schema({nothingSchema, uint64Schema}));
    expectNotOptional(CreateVariantVarSchema({nothingSchema, uint64Schema, uint64Schema}));

    {
        auto [strippedSchema, optionalKind] = StripOptional(CreateVariant8Schema({nothingSchema, uint64Schema}));
        EXPECT_EQ(strippedSchema, uint64Schema);
        EXPECT_EQ(optionalKind, EOptionalKind::Variant8);
    }
    {
        auto [strippedSchema, optionalKind] = StripOptional(CreateVariantVarSchema({nothingSchema, uint64Schema}));
        EXPECT_EQ(strippedSchema, uint64Schema);
        EXPECT_EQ(optionalKind, EOptionalKind::VariantVar);
    }
}

TEST(TSkiffSchemaDescriptionTest, MatchesOptionalSingular)
{
    auto nothingSchema = CreateSimpleTypeSchema(EWireType::Nothing);
    auto uint64Schema = CreateSimpleTypeSchema(EWireType::Uint64);

    EXPECT_TRUE(MatchesOptionalSingular(CreateVariant8Schema({nothingSchema, nothingSchema})));
    EXPECT_TRUE(MatchesOptionalSingular(CreateVariantVarSchema({nothingSchema, nothingSchema})));
    EXPECT_FALSE(MatchesOptionalSingular(nothingSchema));
    EXPECT_FALSE(MatchesOptionalSingular(CreateVariant8Schema({nothingSchema, uint64Schema})));
}

TEST(TSkiffSchemaDescriptionTest, KeySwitchColumn)
{
    {
        auto schema = CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::Uint64)->SetName("Foo"),
            CreateSimpleTypeSchema(EWireType::Boolean)->SetName("$key_switch"),
        });

        auto tableDescriptionList = CreateTableDescriptionList({schema}, RangeIndexColumnName, RowIndexColumnName);
        EXPECT_EQ(std::ssize(tableDescriptionList), 1);
        EXPECT_EQ(tableDescriptionList[0].KeySwitchFieldIndex, std::optional<size_t>(1));
    }
    {
        auto schema = CreateTupleSchema({
            CreateSimpleTypeSchema(EWireType::Uint64)->SetName("$key_switch"),
        });

        try {
            auto tableDescriptionList = CreateTableDescriptionList({schema}, RangeIndexColumnName, RowIndexColumnName);
            ADD_FAILURE();
        } catch (const std::exception& e) {
            EXPECT_THAT(e.what(), testing::HasSubstr("Column \"$key_switch\" has unexpected Skiff type"));
        }
    }
}

TEST(TSkiffSchemaDescriptionTest, DisallowEmptyNames)
{
    auto schema = CreateTupleSchema({
        CreateSimpleTypeSchema(EWireType::Uint64)->SetName("Foo"),
        CreateSimpleTypeSchema(EWireType::Int64)->SetName(""),
    });

    try {
        CreateTableDescriptionList({schema}, RangeIndexColumnName, RowIndexColumnName);
        ADD_FAILURE();
    } catch (const std::exception& e) {
        EXPECT_THAT(e.what(), testing::HasSubstr("must have a name"));
    }
}

TEST(TSkiffSchemaDescriptionTest, WrongRowType)
{
    auto schema = CreateRepeatedVariant16Schema({
        CreateSimpleTypeSchema(EWireType::Uint64)->SetName("Foo"),
        CreateSimpleTypeSchema(EWireType::Uint64)->SetName("Bar"),
    });

    try {
        CreateTableDescriptionList({schema}, RangeIndexColumnName, RowIndexColumnName);
        ADD_FAILURE();
    } catch (const std::exception& e) {
        EXPECT_THAT(e.what(), testing::HasSubstr("Invalid wire type for table row"));
    }
}

TEST(TSkiffSchemaDescriptionTest, OtherColumnsOk)
{
    auto schema = CreateTupleSchema({
        CreateSimpleTypeSchema(EWireType::Uint64)->SetName("Foo"),
        CreateSimpleTypeSchema(EWireType::Uint64)->SetName("Bar"),
        CreateSimpleTypeSchema(EWireType::Yson32)->SetName("$other_columns"),
    });

    auto tableDescriptionList = CreateTableDescriptionList({schema}, RangeIndexColumnName, RowIndexColumnName);
    ASSERT_EQ(std::ssize(tableDescriptionList), 1);
    ASSERT_EQ(tableDescriptionList[0].HasOtherColumns, true);
}

TEST(TSkiffSchemaDescriptionTest, OtherColumnsWrongType)
{
    auto schema = CreateTupleSchema({
        CreateSimpleTypeSchema(EWireType::Uint64)->SetName("Foo"),
        CreateSimpleTypeSchema(EWireType::Uint64)->SetName("Bar"),
        CreateSimpleTypeSchema(EWireType::Uint64)->SetName("$other_columns"),
    });

    try {
        CreateTableDescriptionList({schema}, RangeIndexColumnName, RowIndexColumnName);
        ADD_FAILURE();
    } catch (const std::exception& e) {
        EXPECT_THAT(e.what(), testing::HasSubstr("Invalid wire type for column \"$other_columns\""));
    }
}

TEST(TSkiffSchemaDescriptionTest, OtherColumnsWrongPlace)
{
    auto schema = CreateTupleSchema({
        CreateSimpleTypeSchema(EWireType::Uint64)->SetName("Foo"),
        CreateSimpleTypeSchema(EWireType::Uint64)->SetName("$other_columns"),
        CreateSimpleTypeSchema(EWireType::Uint64)->SetName("Bar"),
    });

    try {
        CreateTableDescriptionList({schema}, RangeIndexColumnName, RowIndexColumnName);
        ADD_FAILURE();
    } catch (const std::exception& e) {
        EXPECT_THAT(e.what(), testing::HasSubstr("Invalid placement of special column \"$other_columns\""));
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT
