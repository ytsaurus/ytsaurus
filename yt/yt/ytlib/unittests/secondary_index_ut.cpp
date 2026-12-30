#include <yt/yt/ytlib/api/native/secondary_index_modification.h>

#include <yt/yt/library/query/secondary_index/schema.h>

#include <yt/yt/library/query/engine_api/column_evaluator.h>

#include <yt/yt/library/query/unittests/helpers/helpers.h>

#include <yt/yt/client/table_client/comparator.h>
#include <yt/yt/client/tablet_client/table_mount_cache.h>

#include <yt/yt/core/test_framework/framework.h>

#include <util/random/shuffle.h>

namespace NYT::NQueryClient {
namespace {

using namespace NApi;
using namespace NApi::NNative;
using namespace NConcurrency;
using namespace NTableClient;
using namespace NTabletClient;

using NTabletClient::EErrorCode::UniqueIndexConflict;

////////////////////////////////////////////////////////////////////////////////

const int StressIterationCount = 10'000;

const int UnrequiredIsEvaluatedPercentChance = 20;
const int ValueIsAggregatedPercentChance = 20;
const int ValueHasLockPercentChance = 20;
const int ColumnHasGroupPercentChance = 20;
const int TypeFlipPercentChance = 10;

const auto BasicTableSchema = New<TTableSchema>(std::vector{
    TColumnSchema("key", EValueType::Int64, ESortOrder::Ascending),
    TColumnSchema("value", EValueType::Int64),
}, true, true);

const auto BasicIndexSchema = New<TTableSchema>(std::vector{
    TColumnSchema("value", EValueType::Int64, ESortOrder::Ascending),
    TColumnSchema("key", EValueType::Int64, ESortOrder::Ascending),
    TColumnSchema("$empty", EValueType::Int64),
}, true, true);

const TIndexInfo DefaultIndexInfo = [] {
    TIndexInfo info;
    info.Kind = ESecondaryIndexKind::FullSync;
    info.Correspondence = ETableToIndexCorrespondence::Bijective;
    return info;
}();

////////////////////////////////////////////////////////////////////////////////

ERowModificationType GetModificationType(const TRowModification& modification)
{
    return Visit(modification,
        [] (const NRowModifications::TWriteRow&) {
            return ERowModificationType::Write;
        },
        [] (const NRowModifications::TDeleteRow&) {
            return ERowModificationType::Delete;
        },
        [] (const NRowModifications::TVersionedWriteRow&) {
            return ERowModificationType::VersionedWrite;
        },
        [] (const NRowModifications::TWriteAndLockRow&) {
            return ERowModificationType::WriteAndLock;
        });
}

////////////////////////////////////////////////////////////////////////////////

TTableMountInfoPtr MakeFrom(TTableSchemaPtr primarySchema)
{
    auto mountInfo = New<TTableMountInfo>();
    mountInfo->Schemas[ETableSchemaKind::Write] = primarySchema->ToWrite();
    mountInfo->Schemas[ETableSchemaKind::Lookup] = primarySchema->ToLookup();
    mountInfo->Schemas[ETableSchemaKind::Primary] = std::move(primarySchema);

    return mountInfo;
}

////////////////////////////////////////////////////////////////////////////////

const std::vector<ESimpleLogicalValueType> TestedTypes = {
    ESimpleLogicalValueType::Int64,
    ESimpleLogicalValueType::Uint64,
    ESimpleLogicalValueType::String,
    ESimpleLogicalValueType::Double,
    ESimpleLogicalValueType::Boolean,
};

const std::vector<TColumnSchema> AllColumns{
    {"Hera", MakeLogicalType(ESimpleLogicalValueType::Int64, /*required*/ false)},
    {"Zeus", MakeLogicalType(ESimpleLogicalValueType::Int64, /*required*/ true)},
    {"Apollo", MakeLogicalType(ESimpleLogicalValueType::Uint64, /*required*/ false)},
    {"Ares", MakeLogicalType(ESimpleLogicalValueType::Uint64, /*required*/ true)},
    {"Dionysus", MakeLogicalType(ESimpleLogicalValueType::Double, /*required*/ false)},
    {"Chaos", MakeLogicalType(ESimpleLogicalValueType::Double, /*required*/ true)},
    // {"Chronos", MakeLogicalType(ESimpleLogicalValueType::Any, /*required*/ false)},
    // {"Athena", MakeLogicalType(ESimpleLogicalValueType::Any, /*required*/ true)},
    {"Eros", MakeLogicalType(ESimpleLogicalValueType::Boolean, /*required*/ false)},
    {"Artemis", MakeLogicalType(ESimpleLogicalValueType::Boolean, /*required*/ true)},
    {"Aether", MakeLogicalType(ESimpleLogicalValueType::String, /*required*/ false)},
    {"Aphrodite", MakeLogicalType(ESimpleLogicalValueType::String, /*required*/ true)},
};

////////////////////////////////////////////////////////////////////////////////

class TSecondaryIndexTest
    : public ::testing::Test
{
public:
    void RunWithSingleRow(
        TRandomExpressionGenerator& generator,
        TTableSchemaPtr tableSchema,
        TTableSchemaPtr indexSchema,
        ESecondaryIndexKind kind,
        TTableSchemaPtr evaluatedColumns = nullptr)
    {
        auto columnCount = tableSchema->GetColumnCount();
        auto row = generator.GenerateRandomRow(columnCount);
        auto modification = TUnversionedSubmittedRow{
            .Command = EWireProtocolCommand::WriteRow,
            .Row = row,
            .Locks = {},
            .SequentialId = 0,
        };
        auto indexInfo = TIndexInfo();
        indexInfo.Kind = kind;
        indexInfo.EvaluatedColumnsSchema = std::move(evaluatedColumns);

        auto modifications = Run(
            std::move(tableSchema),
            std::move(indexSchema),
            TRange(&modification, 1),
            {},
            indexInfo);

        THROW_ERROR_EXCEPTION_IF(modifications.Size() != 1,
            "Expected a single index modification, got %v",
            modifications.Size());

        auto indexModification = modifications[0];
        auto modificationType = GetModificationType(indexModification);
        THROW_ERROR_EXCEPTION_IF(modificationType != ERowModificationType::Write,
            "Expected a write modification, got %v",
            modificationType);

        const auto& indexWrite = std::get<NRowModifications::TWriteRow>(indexModification);
        for (auto val : indexWrite.Row) {
            auto primaryIndex = val.Id;
            if (primaryIndex >= columnCount) {
                continue;
            }
            EXPECT_EQ(TUnversionedRow(row)[primaryIndex], val);
        }
    }

    TSharedRange<TRowModification> Run(
        TTableSchemaPtr tableSchema,
        TTableSchemaPtr indexSchema,
        TRange<TUnversionedSubmittedRow> tableModifications = {},
        TRange<TUnversionedRow> initRows = {},
        TIndexInfo indexInfo = DefaultIndexInfo)
    {
        auto keyCC = tableSchema->GetKeyColumnCount();

        auto tableMountInfo = MakeFrom(std::move(tableSchema));

        auto indexMountInfo = MakeFrom(std::move(indexSchema));

        auto modifier = CreateSecondaryIndexModifier(
            MakeMockLookuper(initRows, keyCC),
            std::move(tableMountInfo),
            {std::move(indexInfo)},
            {indexMountInfo},
            tableModifications);

        WaitForFast(modifier->LookupRows())
            .ThrowOnError();

        TSharedRange<TRowModification> indexModifications;

        WaitForFast(modifier->OnIndexModifications([&] (
                NYPath::TYPath,
                TNameTablePtr,
                TSharedRange<TRowModification> modifications)
            {
                indexModifications = std::move(modifications);
            }))
            .ThrowOnError();

        return indexModifications;
    }

    std::function<TLookupSignature> MakeMockLookuper(TRange<TUnversionedRow> initRows, int keyWidth)
    {
        THashMap<TLegacyKey, TUnversionedRow> allRows;
        for (auto row : initRows) {
            EmplaceOrCrash(
                allRows,
                RowBuffer_->CaptureRow(row.FirstNElements(keyWidth), /*captureValues*/ false),
                row);
        }

        return [allRows = std::move(allRows)] (
            const NYPath::TYPath& /* path */,
            NTableClient::TNameTablePtr /* nameTable */,
            TSharedRange<TLegacyKey> keys,
            const TLookupRowsOptions& options)
        {
            std::vector<TUnversionedRow> response;
            response.reserve(keys.size());
            for (auto key : keys) {
                auto it = allRows.find(key);
                if (it != allRows.end()) {
                    response.push_back(it->second);
                } else if (options.KeepMissingRows) {
                    response.push_back({});
                }
            }
            return MakeFuture(MakeSharedRange(std::move(response)));
        };
    }

    void ExpectError(TError error, const std::string& substring)
    {
        THROW_ERROR_EXCEPTION_IF(error.IsOK(), "Expected error");

        THROW_ERROR_EXCEPTION_IF(!error.GetMessage().contains(substring),
            "Expected error message to contain %Qv, got %Qv",
            substring,
            error.GetMessage());
    }

protected:
    const TRowBufferPtr RowBuffer_ = New<TRowBuffer>();
    TFastRng64 Rng_{4};

    void ApplyRandomModifiers(TColumnSchema& column, bool key)
    {
        static const std::vector<std::string> Locks{"L1", "L2"};
        static const std::vector<std::string> Groups{"G1", "G2"};
        static const std::vector<std::string> Aggregates{"max", "min"};

        if (Rng_.Uniform(100) < TypeFlipPercentChance) {
            auto newType = TestedTypes[Rng_.Uniform(TestedTypes.size())];
            auto required = Rng_.Uniform(2) == 1;
            column.SetLogicalType(MakeLogicalType(newType, required));
        }

        if (key) {
            if (!column.Required() && Rng_.Uniform(100) < UnrequiredIsEvaluatedPercentChance) {
                switch (column.GetWireType()) {
                    case EValueType::Int64:
                        column.SetExpression("1");
                        break;

                    case EValueType::Uint64:
                        column.SetExpression("1u");
                        break;

                    case EValueType::String:
                        column.SetExpression("\"sample_text\"");
                        break;

                    case EValueType::Double:
                        column.SetExpression("1.0");
                        break;

                    case EValueType::Boolean:
                        column.SetExpression("true");
                        break;

                    default: {
                        YT_ABORT();
                    }
                }
            }
        } else {
            if (Rng_.Uniform(100) < ValueIsAggregatedPercentChance) {
                column.SetAggregate(Aggregates[Rng_.Uniform(Aggregates.size())]);
            }
            if (Rng_.Uniform(100) < ValueHasLockPercentChance) {
                column.SetLock(Locks[Rng_.Uniform(Locks.size())]);
            }
        }

        if (Rng_.Uniform(100) < ColumnHasGroupPercentChance) {
            column.SetGroup(Groups[Rng_.Uniform(Groups.size())]);
        }
    }

    std::vector<TColumnSchema> MakeRandomSchema()
    {
        auto columns = AllColumns;
        Shuffle(columns.begin(), columns.end());
        columns.resize(2 + Rng_.Uniform(columns.size() - 1));

        auto keyColumnCount = 1 + Rng_.Uniform(columns.size() - 1);

        for (size_t index = 0; index < columns.size(); ++index) {
            ApplyRandomModifiers(columns[index], index < keyColumnCount);
            if (index < keyColumnCount) {
                columns[index].SetSortOrder(ESortOrder::Ascending);
                continue;
            }
        }

        return columns;
    }

    std::pair<TTableSchemaPtr, TTableSchemaPtr> MakeRandomTableAndIndexSchemas()
    {
        auto tableColumns = MakeRandomSchema();

        auto indexColumns = tableColumns;
        Shuffle(indexColumns.begin(), indexColumns.end());
        indexColumns.resize(1 + Rng_.Uniform(indexColumns.size()));

        auto indexKeyColumnCount = 1 + Rng_.Uniform(indexColumns.size());
        for (size_t index = 0; index < indexColumns.size(); ++index) {
            auto& column = indexColumns[index];
            if (index < indexKeyColumnCount) {
                column.SetSortOrder(ESortOrder::Ascending);
            } else {
                column.SetSortOrder(std::nullopt);
            }
            column.SetAggregate(std::nullopt);
            column.SetLock(std::nullopt);
            column.SetGroup(std::nullopt);
            ApplyRandomModifiers(column, index < indexKeyColumnCount);
        }

        if (indexKeyColumnCount == indexColumns.size()) {
            indexColumns.push_back({"$empty", EValueType::Int64});
        }

        auto tableSchema = New<TTableSchema>(std::move(tableColumns), /*strict*/ true, true);
        auto indexSchema = New<TTableSchema>(std::move(indexColumns), true, /*unique keys*/ true);

        ValidateTableSchema(*tableSchema, true);
        ValidateTableSchema(*indexSchema, true);

        return {tableSchema, indexSchema};
    }
};

TEST_F(TSecondaryIndexTest, Basic)
{
    TRandomExpressionGenerator generator{
        .Schema = BasicTableSchema,
        .RowBuffer = RowBuffer_,
    };

    RunWithSingleRow(generator, BasicTableSchema, BasicIndexSchema, ESecondaryIndexKind::FullSync);
}

TEST_F(TSecondaryIndexTest, Sorted)
{
    auto unsortedSchema = New<TTableSchema>(std::vector{
        TColumnSchema("value1", EValueType::Int64),
        TColumnSchema("value2", EValueType::Int64),
    }, true, true);

    auto sortedSchema = New<TTableSchema>(std::vector{
        TColumnSchema("value2", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("value1", EValueType::Int64),
    }, true, true);

    EXPECT_THROW_THAT(
        Run(unsortedSchema, sortedSchema, {}),
        testing::HasSubstr("must be sorted"));

    EXPECT_THROW_THAT(
        Run(sortedSchema, unsortedSchema, {}),
        testing::HasSubstr("must be sorted"));
}

TEST_F(TSecondaryIndexTest, Unique)
{
    auto nonUniqueSchema = New<TTableSchema>(std::vector{
        TColumnSchema("key1", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("key2", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("value1", EValueType::Int64),
        TColumnSchema("value2", EValueType::Int64),
    }, true, false);

    auto uniqueSchema = New<TTableSchema>(std::vector{
        TColumnSchema("key2", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("key1", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("value1", EValueType::Int64),
        TColumnSchema("value2", EValueType::Int64),
        TColumnSchema()
    }, true, true);

    EXPECT_THROW_THAT(
        Run(nonUniqueSchema, uniqueSchema, {}),
        testing::HasSubstr("must have unique keys"));

    EXPECT_THROW_THAT(
        Run(uniqueSchema, nonUniqueSchema, {}),
        testing::HasSubstr("must have unique keys"));
}

TEST_F(TSecondaryIndexTest, IndexMustHaveAllTableKeys)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("key1", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("key2", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("key3", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("value", EValueType::Int64),
    }, true, true);

    auto indexSchema = New<TTableSchema>(std::vector{
        TColumnSchema("value", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("key1", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("key2", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("$empty", EValueType::Int64),
    }, true, true);

    EXPECT_THROW_THAT(
        Run(std::move(tableSchema), std::move(indexSchema), {}),
        testing::HasSubstr("missing in the index"));
}

TEST_F(TSecondaryIndexTest, IndexCannotHaveExtraValues)
{
    auto indexSchema = New<TTableSchema>(std::vector{
        TColumnSchema("value", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("key", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("value2", EValueType::Int64),
    }, true, true);

    EXPECT_THROW_THAT(
        Run(BasicTableSchema, std::move(indexSchema), {}),
        testing::HasSubstr("missing in the table schema"));
}

TEST_F(TSecondaryIndexTest, TypeMismatch)
{
    auto indexSchema = New<TTableSchema>(std::vector{
        TColumnSchema(
            "value",
            MakeLogicalType(ESimpleLogicalValueType::Int64, /*required*/ true),
            ESortOrder::Ascending),
        TColumnSchema("key", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("$empty", EValueType::Int64),
    }, true, true);

    EXPECT_THROW_THAT(
        Run(BasicTableSchema, std::move(indexSchema), {}),
        testing::HasSubstr("Type mismatch"));
}

TEST_F(TSecondaryIndexTest, IndexOnAggregate)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("key1", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("value", EValueType::Int64)
            .SetAggregate("max"),
        TColumnSchema("value2", EValueType::Int64),
    }, true, true);

    auto indexSchema = New<TTableSchema>(std::vector{
        TColumnSchema("value", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("key1", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("$empty", EValueType::Int64),
    }, true, true);

    EXPECT_THROW_THAT(
        Run(std::move(tableSchema), std::move(indexSchema), {}),
        testing::HasSubstr("Cannot create index on an aggregate column"));
}

TEST_F(TSecondaryIndexTest, SingleIndexLock)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("key1", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("key2", EValueType::String, ESortOrder::Ascending),
        TColumnSchema("value1", EValueType::Int64)
            .SetLock("alpha"),
        TColumnSchema("value2", EValueType::Int64)
            .SetLock("beta"),
    }, true, true);

    auto indexSchema = New<TTableSchema>(std::vector{
        TColumnSchema("value1", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("key1", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("key2", EValueType::String, ESortOrder::Ascending),
        TColumnSchema("value2", EValueType::Int64),
    }, true, true);

    EXPECT_THROW_THAT(
        Run(std::move(tableSchema), std::move(indexSchema)),
        testing::HasSubstr("must have same lock group"));
}

TEST_F(TSecondaryIndexTest, EvaluatedColumns)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("key1", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("key2", EValueType::String, ESortOrder::Ascending),
        TColumnSchema("value1", EValueType::Int64)
            .SetLock("alpha"),
        TColumnSchema("value2", EValueType::Int64)
            .SetLock("beta"),
    }, true, true);

    auto indexSchema = New<TTableSchema>(std::vector{
        TColumnSchema("eva1", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("key1", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("key2", EValueType::String, ESortOrder::Ascending),
        TColumnSchema("eva2", EValueType::Int64),
    }, true, true);

    auto evaluatedColumns = New<TTableSchema>(std::vector{
        TColumnSchema("eva1", EValueType::Int64).SetExpression("-key1"),
        TColumnSchema("eva2", EValueType::Int64).SetExpression("-value1"),
    });

    auto indexInfo = TIndexInfo();
    indexInfo.Kind = ESecondaryIndexKind::FullSync;
    indexInfo.EvaluatedColumnsSchema = std::move(evaluatedColumns);

    Run(
        std::move(tableSchema),
        std::move(indexSchema),
        {},
        {},
        indexInfo);
}

TEST_F(TSecondaryIndexTest, UnfoldingDifferentNames)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("key", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("values", ListLogicalType(OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))),
    }, true, true);

    auto indexSchema = New<TTableSchema>(std::vector{
        TColumnSchema("value", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("key", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("$empty", EValueType::Int64),
    }, true, true);

    auto mutableModificationRow = RowBuffer_->AllocateUnversioned(2);
    mutableModificationRow[0] = MakeUnversionedInt64Value(0, 0);
    mutableModificationRow[1] = MakeUnversionedCompositeValue("[1;2;3;4]", 1);

    auto modification = TUnversionedSubmittedRow{
        .Command=EWireProtocolCommand::WriteRow,
        .Row=mutableModificationRow,
        .Locks={},
        .SequentialId=0,
    };

    auto indexInfo = TIndexInfo();
    indexInfo.Kind = ESecondaryIndexKind::Unfolding;
    indexInfo.UnfoldedColumns = TUnfoldedColumns("values", "value");

    auto indexModifications = Run(
        std::move(tableSchema),
        std::move(indexSchema),
        TRange(&modification, 1),
        {},
        indexInfo);

    EXPECT_EQ(indexModifications.size(), 4ul);
}

TEST_F(TSecondaryIndexTest, UnfoldingDifferentNamesEvaluated)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("key", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("values", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64))),
    }, true, true);

    auto indexSchema = New<TTableSchema>(std::vector{
        TColumnSchema("value", SimpleLogicalType(ESimpleLogicalValueType::Int64), ESortOrder::Ascending),
        TColumnSchema("key", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("$empty", EValueType::Int64),
    }, true, true);

    auto evaluatedColumns = New<TTableSchema>(std::vector{
        TColumnSchema("values_evaluated", ListLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Int64)))
            .SetExpression("values"),
    });

    auto mutableModificationRow = RowBuffer_->AllocateUnversioned(2);
    mutableModificationRow[0] = MakeUnversionedInt64Value(0, 0);
    mutableModificationRow[1] = MakeUnversionedCompositeValue("[1;2;3;4]", 1);

    auto modification = TUnversionedSubmittedRow{
        .Command=EWireProtocolCommand::WriteRow,
        .Row=mutableModificationRow,
        .Locks={},
        .SequentialId=0,
    };

    auto indexInfo = TIndexInfo();
    indexInfo.Kind = ESecondaryIndexKind::Unfolding;
    indexInfo.UnfoldedColumns = TUnfoldedColumns("values_evaluated", "value");
    indexInfo.EvaluatedColumnsSchema = std::move(evaluatedColumns);

    auto indexModifications = Run(
        std::move(tableSchema),
        std::move(indexSchema),
        TRange(&modification, 1),
        {},
        indexInfo);

    EXPECT_EQ(indexModifications.size(), 4ul);
}

TEST_F(TSecondaryIndexTest, OverwriteRow)
{
    auto mutableInitRow = RowBuffer_->AllocateUnversioned(2);
    mutableInitRow[0] = MakeUnversionedInt64Value(0, 0);
    mutableInitRow[1] = MakeUnversionedInt64Value(0, 1);
    auto initRow = TUnversionedRow(mutableInitRow);

    auto mutableModificationRow = RowBuffer_->AllocateUnversioned(2);
    mutableModificationRow[0] = MakeUnversionedInt64Value(0, 0);
    mutableModificationRow[1] = MakeUnversionedInt64Value(1, 1);

    auto modification = TUnversionedSubmittedRow{
        .Command=EWireProtocolCommand::WriteRow,
        .Row=mutableModificationRow,
        .Locks={},
        .SequentialId=0,
    };

    auto indexModifications = Run(BasicTableSchema, BasicIndexSchema, TRange(&modification, 1), TRange(&initRow, 1));

    ASSERT_EQ(indexModifications.Size(), 2ul);
    ASSERT_TRUE(
        (GetModificationType(indexModifications[0]) == ERowModificationType::Delete) !=
        (GetModificationType(indexModifications[1]) == ERowModificationType::Delete));
    ASSERT_TRUE(
        (GetModificationType(indexModifications[0]) == ERowModificationType::Write) !=
        (GetModificationType(indexModifications[1]) == ERowModificationType::Write));

    for (auto& im : indexModifications) {
        if (const auto* indexWrite = std::get_if<NRowModifications::TWriteRow>(&im);
            indexWrite)
        {
            EXPECT_EQ(indexWrite->Row[0].Data.Int64, 1);
            EXPECT_EQ(indexWrite->Row[1].Data.Int64, 0);

        } else if (const auto* indexDelete = std::get_if<NRowModifications::TDeleteRow>(&im);
            indexDelete)
        {
            EXPECT_EQ(indexDelete->Key[0].Data.Int64, 0);
            EXPECT_EQ(indexDelete->Key[1].Data.Int64, 0);
        } else {
            GTEST_FAIL();
        }
    }
}

TEST_F(TSecondaryIndexTest, Projection)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("key1", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("key2", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("sum", EValueType::Int64).SetAggregate("sum"),
        TColumnSchema("max", EValueType::Int64).SetAggregate("max"),
        TColumnSchema("plain", EValueType::String),
    }, true, true);
    auto indexSchema = New<TTableSchema>(std::vector{
        TColumnSchema("negated_key1", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("key2", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("sum", EValueType::Int64).SetAggregate("sum"),
        TColumnSchema("max", EValueType::Int64).SetAggregate("max"),
    }, true, true);
    auto evaluatedColumns = New<TTableSchema>(std::vector{
        TColumnSchema("negated_key1", EValueType::Int64).SetExpression("-key1"),
    });

    auto row = RowBuffer_->AllocateUnversioned(5);
    row[0] = MakeUnversionedInt64Value(1, 0);
    row[1] = MakeUnversionedInt64Value(2, 1);
    row[2] = MakeUnversionedInt64Value(3, 2, EValueFlags::Aggregate);
    row[3] = MakeUnversionedInt64Value(4, 3, EValueFlags::Aggregate);
    row[4] = MakeUnversionedStringValue("unused", 4);
    auto modification = TUnversionedSubmittedRow{
        .Command = EWireProtocolCommand::WriteRow,
        .Row = row,
        .Locks = {},
        .SequentialId = 0,
    };

    auto indexInfo = TIndexInfo();
    indexInfo.Kind = ESecondaryIndexKind::Projection;
    indexInfo.EvaluatedColumnsSchema = evaluatedColumns;
    auto modifications = Run(
        tableSchema,
        indexSchema,
        TRange(&modification, 1),
        {},
        indexInfo);

    ASSERT_EQ(modifications.Size(), 1u);
    const auto& write = std::get<NRowModifications::TWriteRow>(modifications[0]);
    ASSERT_EQ(write.Row.GetCount(), 4);
    EXPECT_EQ(write.Row[0].Data.Int64, -1);
    EXPECT_EQ(write.Row[1].Data.Int64, 2);
    EXPECT_EQ(write.Row[2].Data.Int64, 3);
    EXPECT_EQ(write.Row[3].Data.Int64, 4);
    EXPECT_TRUE(Any(write.Row[2].Flags & EValueFlags::Aggregate));
    EXPECT_TRUE(Any(write.Row[3].Flags & EValueFlags::Aggregate));

    row[2].Flags = EValueFlags::None;
    EXPECT_THROW_THAT(
        Run(tableSchema, indexSchema, TRange(&modification, 1), {}, indexInfo),
        testing::HasSubstr("accepts only aggregate deltas"));
    row[2].Flags = EValueFlags::Aggregate;

    modification.Command = EWireProtocolCommand::DeleteRow;
    EXPECT_THROW_THAT(
        Run(tableSchema, indexSchema, TRange(&modification, 1), {}, indexInfo),
        testing::HasSubstr("Cannot delete rows"));
}

TEST_F(TSecondaryIndexTest, ProjectionSchemaValidation)
{
    auto tableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("key", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("value", EValueType::Int64),
    }, true, true);
    auto indexSchema = New<TTableSchema>(std::vector{
        TColumnSchema("key", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("value", EValueType::Int64).SetAggregate("sum"),
    }, true, true);
    auto indexInfo = TIndexInfo();
    indexInfo.Kind = ESecondaryIndexKind::Projection;

    EXPECT_THROW_THAT(
        Run(tableSchema, indexSchema, {}, {}, indexInfo),
        testing::HasSubstr("cannot use non-aggregate table column"));

    auto sumTableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("key", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("value", EValueType::Int64).SetAggregate("sum"),
    }, true, true);
    auto nonAggregateIndexSchema = New<TTableSchema>(std::vector{
        TColumnSchema("key", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("value", EValueType::Int64),
    }, true, true);
    EXPECT_THROW_THAT(
        Run(sumTableSchema, nonAggregateIndexSchema, {}, {}, indexInfo),
        testing::HasSubstr("must be aggregate"));

    auto maxTableSchema = New<TTableSchema>(std::vector{
        TColumnSchema("key", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("value", EValueType::Int64).SetAggregate("max"),
    }, true, true);
    EXPECT_THROW_THAT(
        Run(maxTableSchema, indexSchema, {}, {}, indexInfo),
        testing::HasSubstr("Aggregate function mismatch"));

    auto maxIndexSchema = New<TTableSchema>(std::vector{
        TColumnSchema("key", EValueType::Int64, ESortOrder::Ascending),
        TColumnSchema("value", EValueType::Int64).SetAggregate("max"),
    }, true, true);
    auto evaluatedColumns = New<TTableSchema>(std::vector{
        TColumnSchema("evaluated", EValueType::Int64).SetExpression("value"),
    });
    indexInfo.EvaluatedColumnsSchema = evaluatedColumns;
    EXPECT_THROW_THAT(
        Run(maxTableSchema, maxIndexSchema, {}, {}, indexInfo),
        testing::HasSubstr("depends on a non-key column"));
}

TEST_F(TSecondaryIndexTest, Stress)
{
    static const std::vector<ESecondaryIndexKind> TestedKinds{
        ESecondaryIndexKind::FullSync,
        ESecondaryIndexKind::Unique,
    };

    int iterations = StressIterationCount;
    int passedValidation = 0;
    while (iterations--) {
        auto kind = TestedKinds[Rng_.Uniform(TestedKinds.size())];

        TTableSchemaPtr tableSchema, indexSchema;
        bool validationPassed = false;

        try {
            std::tie(tableSchema, indexSchema) = MakeRandomTableAndIndexSchemas();

            ValidateIndexSchema(
                kind,
                *tableSchema,
                *indexSchema,
                /*predicate*/ std::nullopt,
                /*evaluatedColumnsSchema*/ nullptr);
            validationPassed = true;
            passedValidation++;
        } catch (const std::exception& ex) { }

        if (validationPassed) {
            TRandomExpressionGenerator generator{
                .Schema = tableSchema,
                .RowBuffer = RowBuffer_,
            };
            RunWithSingleRow(generator, tableSchema, indexSchema, kind);
        }
    }

    YT_VERIFY(double(passedValidation) / StressIterationCount > 0.1);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NQueryClient
