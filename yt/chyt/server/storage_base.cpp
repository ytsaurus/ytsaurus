#include "storage_base.h"

#include "private.h"
#include "virtual_column.h"

#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/schema.h>

#include <util/generic/string.h>

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

TYtStorageBase::TYtStorageBase(DB::StorageID storageId)
    : DB::IStorage(std::move(storageId))
{
    setVirtuals(VirtualColumns);
}

std::unordered_map<std::string, DB::ColumnSize> TYtStorageBase::EstimateColumnSizes(
    const NTableClient::TTableSchema& schema)
{
    using namespace NTableClient;

    std::unordered_map<std::string, DB::ColumnSize> columnSizes;
    for (const auto& column : schema.Columns()) {
        size_t columnWeight;
        if (column.IsOfV1Type()) {
            auto typeV1 = column.CastToV1Type();
            if (typeV1 == ESimpleLogicalValueType::Any) {
                columnWeight = 10;
            } else if (IsStringLikeType(typeV1)) {
                columnWeight = 5;
            } else {
                columnWeight = 1;
            }
        } else if (DenullifyLogicalType(column.LogicalType())->GetMetatype() == ELogicalMetatype::Decimal) {
            columnWeight = 7;
        } else {
            columnWeight = 20;
        }
        columnSizes.emplace(column.Name(), DB::ColumnSize{
            .data_compressed = columnWeight,
        });
    }

    return columnSizes;
}

TYtStorageBase::TRealAndVirtualColumnNames TYtStorageBase::DecoupleColumns(
    const DB::Names& columnNames,
    const DB::StorageMetadataPtr& metadataSnapshot) const
{
    TRealAndVirtualColumnNames result;
    result.RealColumnNames.reserve(columnNames.size());

    for (const auto& column : columnNames) {
        if (isVirtualColumn(column, metadataSnapshot)) {
            result.VirtualColumnNames.push_back(column);
        } else {
            result.RealColumnNames.push_back(column);
        }
    }

    return result;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
