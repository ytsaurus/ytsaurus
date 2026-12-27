#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/ytlib/table_client/schema.h>

#include <yt/yt/library/heavy_schema_validation/schema_validation.h>

#include <yt/yt/client/table_client/comparator.h>
#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/ytree/convert.h>

namespace NYT::NTableClient {
namespace {

////////////////////////////////////////////////////////////////////////////////

using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

constexpr NComplexTypes::TTypeCompatibilityOptions TypeCompatibilityOptions{
    .AllowStructFieldRenaming = false,
    .AllowStructFieldRemoval = false,
    .IgnoreUnknownRemovedFieldNames = false,
};

////////////////////////////////////////////////////////////////////////////////

class TTableSchemaTest
    : public ::testing::Test
{ };

////////////////////////////////////////////////////////////////////////////////

TEST_F(TTableSchemaTest, ReplicationLogColumnCountForEmptySchema)
{
    auto schema = TTableSchema();
    ASSERT_FALSE(schema.IsSorted());
    EXPECT_EQ(schema.ToReplicationLog()->GetColumnCount(), schema.GetReplicationLogColumnCount());
}

TEST_F(TTableSchemaTest, ReplicationLogColumnCountForOrderedSchema)
{
    for (int columnCount : {0, 1, 4, 32}) {
        SCOPED_TRACE(::testing::Message() << "ColumnCount: " << columnCount);

        auto columns = std::vector<TColumnSchema>();
        for (int columnIndex = 0; columnIndex < columnCount; ++columnIndex) {
            columns.emplace_back("value" + std::to_string(columnIndex), EValueType::String);
        }

        auto schema = TTableSchema(std::move(columns));
        ASSERT_FALSE(schema.IsSorted());
        EXPECT_EQ(schema.ToReplicationLog()->GetColumnCount(), schema.GetReplicationLogColumnCount());
    }
}

TEST_F(TTableSchemaTest, ReplicationLogColumnCountForSortedSchema)
{
    for (int keyColumnCount : {1, 3}) {
        for (int valueColumnCount : {0, 1, 4, 32}) {
            SCOPED_TRACE(::testing::Message()
                << "KeyColumnCount: " << keyColumnCount
                << ", ValueColumnCount: " << valueColumnCount);

            auto columns = std::vector<TColumnSchema>();
            for (int columnIndex = 0; columnIndex < keyColumnCount; ++columnIndex) {
                columns.emplace_back(
                    "key" + std::to_string(columnIndex),
                    EValueType::Int64,
                    ESortOrder::Ascending);
            }

            for (int columnIndex = 0; columnIndex < valueColumnCount; ++columnIndex) {
                columns.emplace_back("value" + std::to_string(columnIndex), EValueType::String);
            }

            auto schema = TTableSchema(std::move(columns));
            ASSERT_TRUE(schema.IsSorted());
            EXPECT_EQ(schema.ToReplicationLog()->GetColumnCount(), schema.GetReplicationLogColumnCount());
        }
    }
}

TEST_F(TTableSchemaTest, ReplicationLogColumnCountWithColumnAttributes)
{
    for (bool sorted : {false, true}) {
        SCOPED_TRACE(::testing::Message() << "Sorted: " << sorted);

        auto columns = std::vector{
            TColumnSchema("key", EValueType::Int64),
            TColumnSchema("renamed_value", OptionalLogicalType(ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))))
                .SetStableName(TColumnStableName("original_value")),
            TColumnSchema("hunk_value", EValueType::String)
                .SetMaxInlineHunkSize(128),
        };
        if (sorted) {
            columns.front().SetSortOrder(ESortOrder::Descending);
        }

        auto schema = TTableSchema(
            std::move(columns),
            /*strict*/ true,
            /*uniqueKeys*/ sorted,
            ETableSchemaModification::None,
            {TDeletedColumn(TColumnStableName("deleted_value"))});
        auto logSchema = schema.ToReplicationLog();
        EXPECT_EQ(logSchema->GetColumnCount(), schema.GetReplicationLogColumnCount());
        EXPECT_EQ(logSchema->GetColumnOrThrow("value:hunk_value").MaxInlineHunkSize(), 128);
        EXPECT_EQ(logSchema->GetHunkColumnIds().size(), 1u);
    }
}

TEST_F(TTableSchemaTest, ColumnSchemaUpdateValidation)
{
    std::vector<std::vector<TColumnSchema>> invalidUpdates{
        // Changing column type in incompatible way is not ok.
        {
            TColumnSchema("Name", EValueType::String),
            TColumnSchema("Name", EValueType::Int64)
        },
        // Changing column sort order from null to something is not ok.
        {
            TColumnSchema("Name", EValueType::String),
            TColumnSchema("Name", EValueType::String)
                .SetSortOrder(ESortOrder::Ascending)
        },
        // Changing column expression is not ok.
        {
            TColumnSchema("Name", EValueType::String)
                .SetSortOrder(ESortOrder::Ascending),
            TColumnSchema("Name", EValueType::String)
                .SetSortOrder(ESortOrder::Ascending)
                .SetExpression("SomeExpression")
        },
        {
            TColumnSchema("Name", EValueType::String)
                .SetSortOrder(ESortOrder::Ascending)
                .SetExpression("SomeExpression"),
            TColumnSchema("Name", EValueType::String)
                .SetSortOrder(ESortOrder::Ascending)
        },
        {
            TColumnSchema("Name", EValueType::String)
                .SetSortOrder(ESortOrder::Ascending)
                .SetExpression("SomeExpression"),
            TColumnSchema("Name", EValueType::String)
                .SetSortOrder(ESortOrder::Ascending)
                .SetExpression("SomeOtherExpression")
        },
        // Changing column aggregate is only allowed if columns was not aggregated.
        {
            TColumnSchema("Name", EValueType::String)
                .SetAggregate(std::string("sum")),
            TColumnSchema("Name", EValueType::String)
        },
        {
            TColumnSchema("Name", EValueType::String)
                .SetAggregate(std::string("sum")),
            TColumnSchema("Name", EValueType::String)
                .SetAggregate(std::string("max"))
        },
    };

    for (const auto& pairOfSchemas : invalidUpdates) {
        ValidateColumnSchema(pairOfSchemas[0]);
        ValidateColumnSchema(pairOfSchemas[1]);
        EXPECT_THROW(
            ValidateColumnSchemaUpdate(
                pairOfSchemas[0],
                pairOfSchemas[1],
                TypeCompatibilityOptions),
            std::exception);
    }

    std::vector<std::vector<TColumnSchema>> validUpdates{
        // Making column aggregated if it wasn't is ok.
        {
            TColumnSchema("Name", EValueType::String),
            TColumnSchema("Name", EValueType::String)
                .SetAggregate(std::string("sum"))
        },
        // Changing column lock is ok.
        {
            TColumnSchema("Name", EValueType::String),
            TColumnSchema("Name", EValueType::String)
                .SetLock("Lock")
        },
        // Making a column not sorted is ok.
        {
            TColumnSchema("Name", EValueType::String)
                .SetSortOrder(ESortOrder::Ascending),
            TColumnSchema("Name", EValueType::String)
        },
        {
            TColumnSchema("Name", EValueType::String)
                .SetLock("Lock"),
            TColumnSchema("Name", EValueType::String)
        },
        {
            TColumnSchema("Name", EValueType::String)
                .SetLock("Lock"),
            TColumnSchema("Name", EValueType::String)
                .SetLock("OtherLock")
        },
        // Changing type in a compatible way is ok.
        {
            TColumnSchema("Name", ESimpleLogicalValueType::Int8),
            TColumnSchema("Name", ESimpleLogicalValueType::Int16),
        },
        {
            TColumnSchema("Name", ESimpleLogicalValueType::Int64),
            TColumnSchema("Name", OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))),
        },
        {
            TColumnSchema("Name", ESimpleLogicalValueType::Null),
            TColumnSchema("Name", OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Null))),
        },
        {
            TColumnSchema("Name", EValueType::Int64),
            TColumnSchema("Name", EValueType::Any),
        },
    };

    for (const auto& pairOfSchemas : validUpdates) {
        ValidateColumnSchema(pairOfSchemas[0]);
        ValidateColumnSchema(pairOfSchemas[1]);
        ValidateColumnSchemaUpdate(pairOfSchemas[0], pairOfSchemas[1], TypeCompatibilityOptions);
    }
}

TEST_F(TTableSchemaTest, MaxInlineHunkSizeResetValidation)
{
    const auto hunkSchema = TTableSchema({
        TColumnSchema("value", EValueType::String).SetMaxInlineHunkSize(512),
    });
    const auto inlineSchema = TTableSchema({TColumnSchema("value", EValueType::String)});
    const auto incompatibleSchema = TTableSchema({TColumnSchema("value", EValueType::Int64)});

    EXPECT_THROW(ValidateTableSchemaUpdate(hunkSchema, inlineSchema, /*isTableDynamic*/ true), std::exception);

    EXPECT_NO_THROW(ValidateTableSchemaUpdateInternal(
        hunkSchema,
        inlineSchema,
        /*enabledFeatures*/ {},
        /*isTableDynamic*/ true,
        /*isTableEmpty*/ false,
        /*allowAlterKeyColumnToAny*/ false,
        /*allowResetMaxInlineHunkSize*/ true));
    EXPECT_THROW(ValidateTableSchemaUpdateInternal(
        hunkSchema,
        incompatibleSchema,
        /*enabledFeatures*/ {},
        /*isTableDynamic*/ true,
        /*isTableEmpty*/ false,
        /*allowAlterKeyColumnToAny*/ false,
        /*allowResetMaxInlineHunkSize*/ true), std::exception);
}

TEST_F(TTableSchemaTest, TableSchemaValidation)
{
    std::vector<std::vector<TColumnSchema>> invalidSchemas{
        {
            // TTableSchema can't contain invalid columns.
            TColumnSchema("", EValueType::String),
        },
        {
            // Names should be unique.
            TColumnSchema("Name", EValueType::String),
            TColumnSchema("Name", EValueType::String)
        },
        {
            // Key columns should form a prefix.
            TColumnSchema("Key1", EValueType::String)
                .SetSortOrder(ESortOrder::Ascending),
            TColumnSchema("Value", EValueType::String),
            TColumnSchema("Key2", EValueType::String)
                .SetSortOrder(ESortOrder::Ascending)
        },
        {
            // Expression type should match the type of a column.
            TColumnSchema("Key1", EValueType::String)
                .SetSortOrder(ESortOrder::Ascending)
                .SetExpression("Key2"),
            TColumnSchema("Key2", EValueType::Int64)
                .SetSortOrder(ESortOrder::Ascending)
        },
        {
            // Computed columns may only depend on key columns.
            TColumnSchema("Key1", EValueType::String)
                .SetSortOrder(ESortOrder::Ascending)
                .SetExpression("Key2"),
            TColumnSchema("Key2", EValueType::String)
        },
        {
            // Computed columns may only depend on non-computed columns.
            TColumnSchema("Key1", EValueType::String)
                .SetSortOrder(ESortOrder::Ascending)
                .SetExpression("Key2"),
            TColumnSchema("Key2", EValueType::String)
                .SetSortOrder(ESortOrder::Ascending)
                .SetExpression("Key3"),
            TColumnSchema("Key3", EValueType::String)
                .SetSortOrder(ESortOrder::Ascending)
        },
        {
            // Aggregate function should appear in a pre-defined list.
            TColumnSchema("Key1", EValueType::String)
                .SetAggregate(std::string("MyFancyAggregateFunction")),
        },
        {
            // Type of aggregate function should match the type of a column.
            TColumnSchema("Key1", EValueType::String)
                .SetAggregate(std::string("sum"))
        },
        {
            // "Materialized" parameter can only be set with "Expression" parameter.
            TColumnSchema("Key1", EValueType::Int64),
            TColumnSchema("Key2", EValueType::Int64)
                .SetMaterialized(true)
        },
        {
            // Materializable computed columns should be key columns.
            TColumnSchema("Key1", EValueType::Int64),
            TColumnSchema("Key2", EValueType::Int64)
                .SetExpression("Key1 * 2")
                .SetMaterialized(true)
        },
        {
            // Non-materializable computed columns should be non-key columns.
            TColumnSchema("Key1", EValueType::Int64),
            TColumnSchema("Key2", EValueType::Int64)
                .SetSortOrder(ESortOrder::Ascending)
                .SetExpression("Key1 * 2")
                .SetMaterialized(false)
        },
    };

    // There should be no more than MaxColumnLockCount locks.
    std::vector<TColumnSchema> schemaWithManyLocks;
    for (int index = 0; index < MaxColumnLockCount + 1; ++index) {
        schemaWithManyLocks.push_back(TColumnSchema("Name" + ToString(index), EValueType::String)
            .SetLock("Lock" + ToString(index)));
    }

    std::vector<std::vector<TColumnSchema>> validSchemas{
        {
            // Empty schema is valid.
        },
        {
            // Schema without key columns is valid.
            TColumnSchema("Name", EValueType::String)
        },
        {
            // Schema consisting only of key columns is also valid.
            TColumnSchema("Name", EValueType::String)
                .SetSortOrder(ESortOrder::Ascending)
        },
        {
            // Example of a well-formed schema.
            TColumnSchema("Name", EValueType::String)
                .SetSortOrder(ESortOrder::Ascending),
            TColumnSchema("Height", EValueType::Int64)
                .SetSortOrder(ESortOrder::Ascending),
            TColumnSchema("Weight", EValueType::Int64)
                .SetSortOrder(ESortOrder::Ascending),
            TColumnSchema("HeightPlusWeight", EValueType::Int64)
                .SetSortOrder(ESortOrder::Ascending)
                .SetExpression("Height + Weight"),
            TColumnSchema("NormalizedWeight", EValueType::Int64)
                .SetExpression("Weight / Height")
                .SetMaterialized(false),
            TColumnSchema("MaximumActivity", EValueType::Int64)
                .SetAggregate("max"),
            TColumnSchema("SomethingWeird", EValueType::Int64)
                .SetExpression("MaximumActivity / Weight")
                .SetMaterialized(false),
        },
    };

    for (const auto& tableSchema : invalidSchemas) {
        TTableSchema schema(tableSchema);
        EXPECT_THROW(ValidateTableSchemaHeavy(schema, true), std::exception);
    }

    for (const auto& tableSchema : validSchemas) {
        TTableSchema schema(tableSchema);
        ValidateTableSchemaHeavy(schema, false);
    }
}

TEST_F(TTableSchemaTest, TableSchemaUpdateValidation)
{
    TSchemaUpdateEnabledFeatures enabledFeatures{
        true /*EnableStaticTableDropColumn*/,
        true /*EnableStaticTableDropColumn*/
    };

    std::vector<std::vector<TTableSchema>> invalidUpdates{
        {
            // Changing Strict = false to Strict = true is not ok.
            TTableSchema({}, false),
            TTableSchema({}, true)
        },
        {
            // Adding columns when Strict = false is not ok.
            TTableSchema({}, false),
            TTableSchema({
                TColumnSchema("Name", EValueType::String)
            }, false),
        },
        {
            // Removing columns when Strict = true is not ok.
            TTableSchema({
                TColumnSchema("Name", EValueType::String)
            }, true),
            TTableSchema({}, true)
        },
        {
            // Changing columns simultaneously with changing Strict = true to
            // Strict = false is not ok.
            TTableSchema({
                TColumnSchema("Name", EValueType::String)
            }, true),
            TTableSchema({
                TColumnSchema("Name", EValueType::String),
                TColumnSchema("Name2", EValueType::String)
            }, false)
        },
        {
            // Changing positions of key columns is not ok.
            TTableSchema({
                TColumnSchema("Name1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("Name2", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending)
            }),
            TTableSchema({
                TColumnSchema("Name2", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("Name1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending)
            })
        },
        {
            // Changing columns attributes should be validated by ValidateColumnSchemaUpdate function.
            TTableSchema({
                TColumnSchema("Name", EValueType::Int64)
                    .SetAggregate(std::string("sum"))
            }),
            TTableSchema({
                TColumnSchema("Name", EValueType::Int64)
                    .SetAggregate(std::string("max"))
            })
        },
        {
            // It is allowed to add computed column only on creation of a table (in loop below
            // the fourth argument of ValidateTableSchemaUpdate is IsEmpty = false, so the table
            // is considered non-empty).
            TTableSchema({}, true),
            TTableSchema({
                TColumnSchema("Name", EValueType::Int64)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("Name2", EValueType::Int64)
                    .SetSortOrder(ESortOrder::Ascending)
                    .SetExpression("Name")
            })
        },
        {
            // It is allowed to change sort order.
            TTableSchema({
                TColumnSchema("Name", EValueType::Int64)
                    .SetSortOrder(ESortOrder::Ascending),
                }),
            TTableSchema({
                TColumnSchema("Name", EValueType::Int64)
                    .SetSortOrder(ESortOrder::Descending),
            })
        },
        {
            // When making some key column unsorted by removing sort order, unique_keys can no longer be true.
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("KeyName2", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
            }, false /*strict*/, true /*unique_keys*/),
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("KeyName2", EValueType::String),
            }, false /*strict*/, true /*unique_keys*/)
        },
        {
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("KeyName2", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("KeyName3", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
            }, false /*strict*/),
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("KeyName4", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("KeyName3", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("KeyName2", EValueType::String),
            }, false /*strict*/)
        },
        {
            // Deleting a key column from the strict schema is not allowed.
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("KeyName2", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("Value1", EValueType::String)
            }, true /*strict*/, true /*uniqueKeys*/, ETableSchemaModification::None, {}),
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("Value1", EValueType::String)
            }, true /*strict*/, true /*uniqueKeys*/, ETableSchemaModification::None, {
                TDeletedColumn(TColumnStableName("Value")),
            })
        },
        {
            // Removing a column from the deleted column list in the strict schema is not allowed.
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("Value1", EValueType::String)
            }, true /*strict*/, true /*uniqueKeys*/, ETableSchemaModification::None, {
                TDeletedColumn(TColumnStableName("Value")),
            }),
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("Value1", EValueType::String)
            }, true /*strict*/, true /*uniqueKeys*/, ETableSchemaModification::None, {}),
        },
        {
            // Altering key column to EValueType::Any is not allowed.
            TTableSchema({
                TColumnSchema("Name", EValueType::Int64)
                    .SetSortOrder(ESortOrder::Ascending),
                }),
            TTableSchema({
                TColumnSchema("Name", EValueType::Any)
                    .SetSortOrder(ESortOrder::Ascending),
            })
        },
    };

    for (const auto& pairOfSchemas : invalidUpdates) {
        EXPECT_THROW(ValidateTableSchemaUpdateInternal(
            pairOfSchemas[0], pairOfSchemas[1], enabledFeatures), std::exception);
    }

    EXPECT_THROW(ValidateTableSchemaUpdateInternal(
        TTableSchema({
            TColumnSchema("KeyName1", EValueType::String)
                .SetSortOrder(ESortOrder::Ascending),
            TColumnSchema("Name1", EValueType::Int64)
        }, true /*strict*/),
        TTableSchema({
            TColumnSchema("KeyName1", EValueType::String),
            TColumnSchema("Name1", EValueType::Int64)
        }, true /*strict*/),
        enabledFeatures, true /*isDynamicTable*/), std::exception);

    EXPECT_THROW(ValidateTableSchemaUpdateInternal(
        TTableSchema({}, true),
        TTableSchema({}, false),
        enabledFeatures, true /*isDynamicTable*/), std::exception);

    std::vector<std::vector<TTableSchema>> validUpdates{
        {
            // Changing positions of non-key columns when Strict = true is ok.
            TTableSchema({
                TColumnSchema("Name1", EValueType::String),
                TColumnSchema("Name2", EValueType::String)
            }, false),
            TTableSchema({
                TColumnSchema("Name2", EValueType::String),
                TColumnSchema("Name1", EValueType::String)
            }, false)
        },
        {
            // Changing positions of non-key columns when Strict = false is also ok.
            TTableSchema({
                TColumnSchema("Name1", EValueType::String),
                TColumnSchema("Name2", EValueType::String)
            }, false),
            TTableSchema({
                TColumnSchema("Name2", EValueType::String),
                TColumnSchema("Name1", EValueType::String)
            }, false)
        },
        {
            // Adding key columns at the end of key columns prefix when Strict = true is ok.
            TTableSchema({
                TColumnSchema("Name1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending)
            }, true),
            TTableSchema({
                TColumnSchema("Name1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("Name2", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending)
            }, true)
        },
        {
            // Adding non-key columns at arbitrary place (after key columns) when Strict = true is ok.
            TTableSchema({
                TColumnSchema("Name1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending)
            }, true),
            TTableSchema({
                TColumnSchema("Name1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("Name2", EValueType::String)
            }, true)
        },
        {
            // Removing key columns from the end of key columns prefix when Strict = false is ok.
            TTableSchema({
                TColumnSchema("Name1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("Name2", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending)
            }, false),
            TTableSchema({
                TColumnSchema("Name1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending)
            }, false)
        },
        {
            // Removing key columns from arbitrary place when Strict = false is ok.
            TTableSchema({
                TColumnSchema("Name1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("Name2", EValueType::String)
            }, false),
            TTableSchema({
                TColumnSchema("Name1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending)
            }, false)
        },
        {
            // Changing Strict = true to Strict = false without changing anything else is ok.
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("Name1", EValueType::String),
            }, true),
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("Name1", EValueType::String),
            }, false)
        },
        {
            // Making several last key columns non-key (possibly with changing their order) is ok.
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("KeyName2", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("KeyName3", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
            }, false /*strict*/, true /*uniqueKeys*/),
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("KeyName3", EValueType::String),
                TColumnSchema("KeyName2", EValueType::String),
            }, false /*strict*/)
        },
        {
            // We may even make several last key columns non-key and add some new key columns at the same time.
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("KeyName2", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
            }, true /*strict*/),
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("KeyName3", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("KeyName2", EValueType::String),
            }, true /*strict*/)
        },
        {
            // Making table unsorted by removing sort order for all columns is also ok.
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("KeyName2", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
            }, false),
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String),
                TColumnSchema("KeyName2", EValueType::String),
            }, false)
        },
        {
            // Adding a previously unknown column to the deleted column list is ok.
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("Value1", EValueType::String)
            }, true /*strict*/, true /*uniqueKeys*/, ETableSchemaModification::None, {}),
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("Value1", EValueType::String)
            }, true /*strict*/, true /*uniqueKeys*/, ETableSchemaModification::None, {
                TDeletedColumn(TColumnStableName("Value")),
            }),
        },
        {
            // Same as the previous case, but not strict.
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("Value1", EValueType::String)
            }, false /*strict*/, true /*uniqueKeys*/, ETableSchemaModification::None, {}),
            TTableSchema({
                TColumnSchema("KeyName1", EValueType::String)
                    .SetSortOrder(ESortOrder::Ascending),
                TColumnSchema("Value1", EValueType::String)
            }, false /*strict*/, true /*uniqueKeys*/, ETableSchemaModification::None, {
                TDeletedColumn(TColumnStableName("Value")),
            }),
        }
    };

    for (const auto& pairOfSchemas : validUpdates) {
        ValidateTableSchemaUpdateInternal(pairOfSchemas[0], pairOfSchemas[1], enabledFeatures);
    }

    // It is allowed to add computed columns if table is empty.
    ValidateTableSchemaUpdateInternal(
        TTableSchema({
            TColumnSchema("Name", EValueType::Int64)
                .SetSortOrder(ESortOrder::Ascending),
        }, true),
        TTableSchema({
            TColumnSchema("Name", EValueType::Int64)
                .SetSortOrder(ESortOrder::Ascending),
            TColumnSchema("Name2", EValueType::Int64)
                .SetSortOrder(ESortOrder::Ascending)
                .SetExpression("Name")
        }), enabledFeatures, false /*isDynamicTable*/, true /*isEmptyTable*/);
}

////////////////////////////////////////////////////////////////////////////////

class TConstrainedTableSchemaTest
    : public ::testing::Test
{ };

TEST_F(TConstrainedTableSchemaTest, ValidateAlter)
{
    auto schema = TTableSchema({
        TColumnSchema("key", EValueType::String).SetSortOrder(ESortOrder::Ascending),
        TColumnSchema("column1", EValueType::Int64),
    });
    {
        TColumnStableNameToConstraintMap oldConstraints;
        EmplaceOrCrash(oldConstraints, "column1", "BETWEEN 1 AND 3");

        TColumnStableNameToConstraintMap newConstraints;
        EmplaceOrCrash(newConstraints, "column2", "BETWEEN 2 AND 3");

        EXPECT_THROW_WITH_SUBSTRING(
            ValidateConstrainedTableSchemaAlter(schema, schema, oldConstraints, newConstraints, /*isTableEmpty*/ false),
            "Constraint for unknown column");
    }

    {
        TColumnStableNameToConstraintMap oldConstraints;
        EmplaceOrCrash(oldConstraints, "column1", "BETWEEN 1 AND 3");

        TColumnStableNameToConstraintMap newConstraints;
        EmplaceOrCrash(newConstraints, "column1", "BETWEEN 2 AND 3");

        EXPECT_THROW_WITH_SUBSTRING(
            ValidateConstrainedTableSchemaAlter(schema, schema, oldConstraints, newConstraints, /*isTableEmpty*/ false),
            "cannot be changed");
    }

    {
        TColumnStableNameToConstraintMap constraints;
        EmplaceOrCrash(constraints, "column1", "BETWEEN 1 AND 3");

        auto newSchema = TTableSchema({
            TColumnSchema("key", EValueType::String).SetSortOrder(ESortOrder::Ascending),
            TColumnSchema("column1", EValueType::String),
        });

        EXPECT_THROW_WITH_SUBSTRING(
            ValidateConstrainedTableSchemaAlter(schema, newSchema, constraints, constraints, /*isTableEmpty*/ false),
            "Altering type for constrained column is forbidden");
    }

    {

        TColumnStableNameToConstraintMap oldConstraints;
        TColumnStableNameToConstraintMap newConstraints;
        EmplaceOrCrash(newConstraints, "column1", "BETWEEN 2 AND 3");

        EXPECT_THROW_WITH_SUBSTRING(
            ValidateConstrainedTableSchemaAlter(schema, schema, oldConstraints, newConstraints, /*isTableEmpty*/ false),
            "Constraint cannot be added for existing column");
    }
}

////////////////////////////////////////////////////////////////////////////////

using TInferSchemaTestCase = std::tuple<std::vector<const char*>, const char*, bool>;

class TInferSchemaTest
    : public ::testing::Test
    , public ::testing::WithParamInterface<TInferSchemaTestCase>
{ };

TEST_P(TInferSchemaTest, Basic)
{
    const auto& param = GetParam();
    const auto& schemaStrings = std::get<0>(param);
    const auto& resultSchemaString = std::get<1>(param);
    bool discardKeyColumns = std::get<2>(param);

    std::vector<TTableSchemaPtr> schemas;
    for (const auto* schemaString : schemaStrings) {
        schemas.push_back(ConvertTo<TTableSchemaPtr>(TYsonString(TStringBuf(schemaString))));
    }

    TTableSchema resultSchema;
    Deserialize(resultSchema, ConvertToNode(TYsonString(TStringBuf(resultSchemaString))));

    EXPECT_EQ(resultSchema, *InferInputSchema(schemas, discardKeyColumns));
}

auto* schema1 = "[{name=Key1;type=string;sort_order=ascending}; {name=Value1;type=string}]";
auto* schema1k = "[{name=Key1;type=string}; {name=Value1;type=string}]";
auto* schema2 = "[{name=Key2;type=int64;sort_order=ascending}; {name=Value2;type=int64}]";
auto* schema3 = "[{name=Key1;type=string;sort_order=ascending}; {name=Value2;type=int64}]";
auto* schema12 = "[{name=Key1;type=string}; {name=Value1;type=string}; {name=Key2;type=int64}; {name=Value2;type=int64}]";
auto* schema123 = schema12;
auto* schema13 = "[{name=Key1;type=string;sort_order=ascending}; {name=Value1;type=string}; {name=Value2;type=int64}]";
auto* schema13k = "[{name=Key1;type=string}; {name=Value1;type=string}; {name=Value2;type=int64}]";
auto* schema4 = "[{name=ColumnA;type=string;sort_order=ascending}; {name=ColumnB;type=string}]";
auto* schema5 = "[{name=ColumnB;type=string;sort_order=ascending}; {name=ColumnC;type=string;sort_order=ascending;expression=ColumnB}]";
auto* schema45 = "[{name=ColumnA;type=string}; {name=ColumnB;type=string}; {name=ColumnC;type=string}]";

INSTANTIATE_TEST_SUITE_P(
    TInferSchemaTest,
    TInferSchemaTest,
    ::testing::Values(
        TInferSchemaTestCase({schema1}, schema1, false),
        TInferSchemaTestCase({schema1}, schema1k, true),
        TInferSchemaTestCase({schema1, schema3}, schema13, false),
        TInferSchemaTestCase({schema1, schema3}, schema13k, true),
        TInferSchemaTestCase({schema1, schema2}, schema12, false),
        TInferSchemaTestCase({schema1, schema2, schema3}, schema123, false),
        TInferSchemaTestCase({schema4, schema5}, schema45, false)
));

////////////////////////////////////////////////////////////////////////////////

class TInferSchemaInvalidTest
    : public ::testing::Test
    , public ::testing::WithParamInterface<std::vector<const char*>>
{ };

TEST_P(TInferSchemaInvalidTest, Basic)
{
    const auto& schemaStrings = GetParam();

    std::vector<TTableSchemaPtr> schemas;
    for (const auto* schemaString : schemaStrings) {
        schemas.push_back(ConvertTo<TTableSchemaPtr>(TYsonString(TStringBuf(schemaString))));
    }

    EXPECT_THROW(InferInputSchema(schemas, true), std::exception);
}

INSTANTIATE_TEST_SUITE_P(
    TInferSchemaInvalidTest,
    TInferSchemaInvalidTest,
    ::testing::Values(
        std::vector<const char*>{"<strict=%false>[{name=Key1;type=string}]"},
        std::vector<const char*>{"[{name=Key1;type=string}]", "[{name=Key1;type=any}]"}
));

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTableClient
