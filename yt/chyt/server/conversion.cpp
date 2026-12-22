#include "conversion.h"

#include "yt_to_ch_column_converter.h"
#include "ch_to_yt_converter.h"
#include "config.h"
#include "helpers.h"

#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>

#include <library/cpp/iterator/functools.h>

#include <Columns/IColumn.h>

#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>

#include <Storages/ColumnsDescription.h>

namespace NYT::NClickHouseServer {

using namespace NTableClient;
using namespace NLogging;

static const TLogger Logger("Conversion");

////////////////////////////////////////////////////////////////////////////////

DB::DataTypePtr ToDataType(const TComplexTypeFieldDescriptor& descriptor, const TConversionSettingsPtr& settings, bool isReadConversions)
{
    TYTToCHColumnConverter converter(descriptor, settings, isReadConversions);
    return converter.GetDataType();
}

DB::DataTypePtr ToDataType(const TColumnSchema& columnSchema, const TConversionSettingsPtr& settings, bool isReadConversions)
{
    TComplexTypeFieldDescriptor descriptor(columnSchema);
    TYTToCHColumnConverter converter(descriptor, settings, isReadConversions);
    return converter.GetDataType();
}

DB::DataTypes ToDataTypes(const std::vector<TColumnSchema>& schemas, const TConversionSettingsPtr& settings, bool isReadConversions)
{
    DB::DataTypes result;
    result.reserve(ssize(schemas));

    for (int i = 0; i < std::ssize(schemas); ++i) {
        const auto& column = schemas[i];
        result.emplace_back(ToDataType(column, settings, isReadConversions));
    }

    return result;
}

DB::DataTypes ToDataTypes(const TTableSchema& schema, const TConversionSettingsPtr& settings, bool isReadConversions)
{
    return ToDataTypes(schema.Columns(), settings, isReadConversions);
}

DB::NamesAndTypesList ToNamesAndTypesList(const std::vector<TColumnSchema>& schemas, const TConversionSettingsPtr& settings)
{
    const auto& dataTypes = ToDataTypes(schemas, settings);

    DB::NamesAndTypesList result;

    for (int index = 0; index < ssize(schemas); ++index) {
        result.emplace_back(schemas[index].Name(), dataTypes[index]);
    }

    return result;
}

DB::NamesAndTypesList ToNamesAndTypesList(const TTableSchema& schema, const TConversionSettingsPtr& settings)
{
    return ToNamesAndTypesList(schema.Columns(), settings);
}

DB::Block ToHeaderBlock(const std::vector<TColumnSchema>& schemas, const TConversionSettingsPtr &settings)
{
    DB::Block headerBlock;

    auto namesAndTypesList = ToNamesAndTypesList(schemas, settings);

    for (const auto& nameAndTypePair : namesAndTypesList) {
        auto column = nameAndTypePair.type->createColumn();
        headerBlock.insert({ std::move(column), nameAndTypePair.type, nameAndTypePair.name });
    }

    return headerBlock;
}

DB::Block ToHeaderBlock(const TTableSchema& schema, const TConversionSettingsPtr& settings)
{
    return ToHeaderBlock(schema.Columns(), settings);
}

////////////////////////////////////////////////////////////////////////////////

EValueType ToValueType(DB::Field::Types::Which which)
{
    switch (which) {
        case DB::Field::Types::Which::Null:
            return EValueType::Null;
        case DB::Field::Types::Which::Int64:
            return EValueType::Int64;
        case DB::Field::Types::Which::UInt64:
            return EValueType::Uint64;
        case DB::Field::Types::Which::Float64:
            return EValueType::Double;
        case DB::Field::Types::Which::String:
            return EValueType::String;
        default:
            THROW_ERROR_EXCEPTION(
                "ClickHouse physical type %Qv is not supported",
                DB::fieldTypeToString(which));
    }
}

////////////////////////////////////////////////////////////////////////////////

TLogicalTypePtr ToLogicalType(const DB::DataTypePtr& type, const TConversionSettingsPtr& settings)
{
    TCHToYTConverter converter({type}, settings);
    return converter.GetLogicalType();
}

TTableSchema ToTableSchema(const DB::ColumnsDescription& columns, const TKeyColumns& keyColumns, const TConversionSettingsPtr& settings)
{
    std::vector<TString> columnOrder;
    THashSet<TString> usedColumns;

    for (const auto& keyColumnName : keyColumns) {
        if (!columns.has(keyColumnName)) {
            THROW_ERROR_EXCEPTION("Column %Qv is specified as key column but is missing",
                keyColumnName);
        }
        auto columnKind = columns.get(keyColumnName).default_desc.kind;
        if (columnKind != DB::ColumnDefaultKind::Default) {
            THROW_ERROR_EXCEPTION("Key column %Qv is not ordinary, actual column kind is %v", keyColumnName, toString(columnKind));
        }
        columnOrder.emplace_back(keyColumnName);
        usedColumns.emplace(keyColumnName);
    }

    for (const auto& column : columns.getAllPhysical()) {
        if (usedColumns.emplace(column.name).second) {
            columnOrder.emplace_back(column.name);
        }
    }

    std::vector<TColumnSchema> columnSchemas;
    columnSchemas.reserve(columnOrder.size());
    for (int index = 0; index < static_cast<int>(columnOrder.size()); ++index) {
        const auto& name = columnOrder[index];
        const auto& column = columns.get(name);
        const auto& type = ToLogicalType(column.type, settings);
        std::optional<ESortOrder> sortOrder;
        if (index < static_cast<int>(keyColumns.size())) {
            sortOrder = ESortOrder::Ascending;
        }
        columnSchemas.emplace_back(name, type, sortOrder);
    }

    return TTableSchema(columnSchemas);
}

////////////////////////////////////////////////////////////////////////////////

DB::Field ToField(
    const NTableClient::TUnversionedValue& value,
    const NTableClient::TLogicalTypePtr& type)
{
    auto settings = New<TConversionSettings>();
    TYTToCHColumnConverter convertor(TComplexTypeFieldDescriptor(type), settings);
    convertor.InitColumn();
    convertor.ConsumeUnversionedValues(TRange(&value, 1));
    auto resultColumn = convertor.FlushColumn();

    YT_VERIFY(resultColumn->size() == 1);

    return (*resultColumn)[0];
}

void ToUnversionedValue(const DB::Field& field, TUnversionedValue* value)
{
    value->Type = ToValueType(field.getType());
    switch (value->Type) {
        case EValueType::Int64: {
            value->Data.Int64 = field.safeGet<i64>();
            break;
        }
        case EValueType::Uint64: {
            value->Data.Uint64 = field.safeGet<ui64>();
            break;
        }
        case EValueType::Double: {
            value->Data.Double = field.safeGet<double>();
            break;
        }
        case EValueType::Boolean: {
            ui64 fieldValue = field.safeGet<ui64>();
            if (fieldValue > 1) {
                THROW_ERROR_EXCEPTION("Cannot convert value %v to boolean", field.safeGet<ui64>());
            }
            value->Data.Boolean = fieldValue;
            break;
        }
        case EValueType::String: {
            const auto& str = field.safeGet<std::string>();
            value->Data.String = str.data();
            value->Length = str.size();
            break;
        }
        default: {
            THROW_ERROR_EXCEPTION("Unexpected data type %Qlv", value->Type);
        }
    }
}

std::vector<DB::Field> UnversionedRowToFields(
    const NTableClient::TUnversionedRow& row,
    const NTableClient::TTableSchema& schema)
{
    YT_VERIFY(row.GetCount() <= schema.Columns().size());

    std::vector<DB::Field> fields;
    fields.reserve(row.GetCount());

    for (size_t index = 0; index < row.GetCount(); ++index) {
        fields.emplace_back(ToField(row[index], schema.Columns()[index].LogicalType()));
    }

    return fields;
}

////////////////////////////////////////////////////////////////////////////////

std::vector<int> GetColumnIndexToId(
    const TNameTablePtr& nameTable,
    const std::vector<std::string>& columnNames)
{
    std::vector<int> columnIndexToId;
    columnIndexToId.reserve(columnNames.size());

    for (const auto& columnName : columnNames) {
        columnIndexToId.push_back(nameTable->GetIdOrThrow(columnName));
    }

    return columnIndexToId;
}

////////////////////////////////////////////////////////////////////////////////

TUnversionedOwningValue ToUnversionedOwningValue(
    const DB::Field& field,
    const DB::DataTypePtr& dataType,
    const TLogicalTypePtr& logicalTypeHint,
    const TConversionSettingsPtr& settings)
{
    auto column = dataType->createColumn();
    column->insert(field);

    auto block = DB::Block({DB::ColumnWithTypeAndName(std::move(column), dataType, /*name*/ "")});
    TTableSchemaPtr schemaHint;
    if (logicalTypeHint) {
        schemaHint = New<TTableSchema>(std::vector<TColumnSchema>{TColumnSchema{/*name*/ "", logicalTypeHint}});
    }

    auto range = ToRowRange(
        {block, std::move(schemaHint)},
        {dataType},
        /*columnIndexToId*/ {0},
        settings
    );
    return TUnversionedOwningValue(range[0][0], range.ReleaseHolder());
}

TSharedRange<TUnversionedRow> ToRowRange(
    TBlockWithConversionSchema blockAndSchemaHint,
    const std::vector<DB::DataTypePtr>& dataTypes,
    const std::vector<int>& columnIndexToId,
    const TConversionSettingsPtr& settings)
{
    auto mutableRows = ToMutableRowRange(std::move(blockAndSchemaHint), dataTypes, columnIndexToId, settings);
    std::vector<TUnversionedRow> rows(mutableRows.size());

    for (size_t rowIndex = 0; rowIndex < mutableRows.size(); ++rowIndex) {
        rows[rowIndex] = mutableRows[rowIndex];
    }

    return MakeSharedRange(std::move(rows), mutableRows.ReleaseHolder());
}

TSharedMutableRange<TMutableUnversionedRow> ToMutableRowRange(
    TBlockWithConversionSchema blockAndSchemaHint,
    const std::vector<DB::DataTypePtr>& dataTypes,
    const std::vector<int>& columnIndexToId,
    const TConversionSettingsPtr& settings,
    int extraColumnCapacity)
{
    int columnCount = columnIndexToId.size();
    i64 rowCount = blockAndSchemaHint.Block.rows();
    const auto& columns = blockAndSchemaHint.Block.getColumns();
    YT_VERIFY(std::ssize(columns) == columnCount);
    YT_VERIFY(extraColumnCapacity >= 0);

    const auto& schemaHint = blockAndSchemaHint.SchemaHint;
    std::vector<TCHToYTConverter> converters;
    converters.reserve(columnCount);
    for (int columnIndex = 0; columnIndex < columnCount; ++columnIndex) {
        TLogicalTypePtr logicalTypeHint = schemaHint ? schemaHint->Columns()[columnIndex].LogicalType() : nullptr;
        converters.emplace_back(dataTypes[columnIndex], settings, std::move(logicalTypeHint));
    }

    TRowBufferPtr rowBuffer = New<TRowBuffer>();
    std::vector<TMutableUnversionedRow> mutableRows(rowCount);

    for (i64 rowIndex = 0; rowIndex < rowCount; ++rowIndex) {
        mutableRows[rowIndex] = rowBuffer->AllocateUnversioned(columnCount + extraColumnCapacity);
        mutableRows[rowIndex].SetCount(columnCount);
    }

    for (int columnIndex = 0; columnIndex < columnCount; ++columnIndex) {
        auto& converter = converters[columnIndex];
        auto valueRange = converter.ConvertColumnToUnversionedValues(columns[columnIndex]);
        int id = columnIndexToId[columnIndex];
        YT_VERIFY(std::ssize(valueRange) == rowCount);
        for (int rowIndex = 0; rowIndex < rowCount; ++rowIndex) {
            auto& value = mutableRows[rowIndex][columnIndex];
            value = valueRange[rowIndex];
            value.Id = id;
        }
    }

    // Rows are backed up by row buffer, string data is backed up by converters (which
    // hold original columns if necessary).
    return MakeSharedMutableRange(std::move(mutableRows), std::move(converters), std::move(rowBuffer));
}

////////////////////////////////////////////////////////////////////////////////

/*
 * How does it work?
 *
 * Not-null values in bounds are simply converted via ToField function.
 * Null values are replaced with DB::NEGATIVE_INFINITY, because in YT nulls are less than any other values.
 *
 * Only first usedKeyColumnCount columns are converted, other values are discarded.
 *
 * If a key is shorter than provided usedKeyColumnCount, the rest of the key is
 * filled with the first (lower) or last (upper) possible value in column sort order.
 *
 * If provided bounds are exclusive and tryMakeBoundsInclusive is |true|,
 * this functions will try to convert them to inclusive using some heuristics.
 *
 */
TClickHouseKeys ToClickHouseKeys(
    const TKeyBound& lowerBound,
    const TKeyBound& upperBound,
    const NTableClient::TTableSchema& schema,
    const DB::DataTypes& dataTypes,
    int usedKeyColumnCount,
    bool tryMakeBoundsInclusive)
{
    // TODO(buyval01): Handle NaN values in key conditions properly.
    YT_VERIFY(usedKeyColumnCount <= std::ssize(dataTypes));

    auto convertToClickHouseKey = [&] (const TKeyBound& ytBound) {
        std::vector<DB::FieldRef> chKey(usedKeyColumnCount);

        int ytBoundSize = ytBound.Prefix.GetCount();
        int prefixSizeToConvert = std::min(usedKeyColumnCount, ytBoundSize);

        bool cutAtPlainTzColumn = false;
        for (int index = 0; index < prefixSizeToConvert; ++index) {
            const auto& value = ytBound.Prefix[index];
            auto logicalType = schema.Columns()[index].LogicalType();

            if (value.Type == EValueType::Null && IsOptionalTzTypeReadAsTuple(logicalType)) {
                chKey[index] = dataTypes[index]->getDefault();
            } else if (value.Type == EValueType::Null) {
                // NOTE(dakovalkov): In YT nulls are less than any other value, so replace them with DB::NEGATIVE_INFINITY.
                // It is a special null value which is treated appropriately in KeyCondition.
                chKey[index] = DB::NEGATIVE_INFINITY;
            } else {
                chKey[index] = ToField(value, logicalType);
            }

            // Several YT values of a tz column read as a plain CH value may be mapped to the same CH value,
            // so a YT bound does not restrict CH values of this column to be strictly less (or greater)
            // than the converted one, and does not restrict the following columns at all.
            // E.g. a bound (DateTime64(42)|'Europe/Moscow', 5) bounds rows (DateTime64(42)|<other tz>, <anything>) as well.
            // To keep the CH bound conservative, the bound is cut right after such a column and made inclusive.
            if (IsTzTypeReadAsPlainValue(logicalType)) {
                prefixSizeToConvert = index + 1;
                cutAtPlainTzColumn = true;
                break;
            }
        }

        // Key shortening always makes it inclusive.
        bool isInclusive = ytBound.IsInclusive || ytBoundSize > usedKeyColumnCount || cutAtPlainTzColumn;

        if (!isInclusive && tryMakeBoundsInclusive && prefixSizeToConvert > 0) {
            int lastConvertedIndex = prefixSizeToConvert - 1;

            std::optional<DB::Field> adjustedValue;
            bool descending = schema.Columns()[lastConvertedIndex].SortOrder() == ESortOrder::Descending;
            if (ytBound.IsUpper != descending) {
                adjustedValue = TryDecrementFieldValue(chKey[lastConvertedIndex], dataTypes[lastConvertedIndex]);
            } else {
                adjustedValue = TryIncrementFieldValue(chKey[lastConvertedIndex], dataTypes[lastConvertedIndex]);
            }
            if (adjustedValue) {
                chKey[lastConvertedIndex] = std::move(*adjustedValue);
                // We successfully converted an exclusive bound to inclusive one.
                isInclusive = true;
            }
        }

        // Fill remaining suffix in physical key order.
        for (int index = prefixSizeToConvert; index < usedKeyColumnCount; ++index) {
            // For an inclusive bound we should set a value which will not shorten our range.
            // Such value is the last value in sort order for an upper bound, or the first for a lower bound.
            // For an exclusive bound we can set any value, because it will only extend our range.
            // But to keep our keys as accurate as possible, we need to set a value which will extend our range the least.
            // Such value is an opposite to a value we chose for an inclusive bound.
            bool descending = schema.Columns()[index].SortOrder() == ESortOrder::Descending;
            if (ytBound.IsUpper ^ isInclusive ^ descending) {
                chKey[index] = GetMinimumTypeValue(dataTypes[index]);
            } else {
                chKey[index] = GetMaximumTypeValue(dataTypes[index]);
            }
        }

        return chKey;
    };

    TClickHouseKeys result;
    result.MinKey = convertToClickHouseKey(lowerBound);
    result.MaxKey = convertToClickHouseKey(upperBound);

    return result;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
