#include "key_column_names.h"

#include <yt/yt/client/table_client/schema.h>

#include <library/cpp/yt/string/string.h>

#include <util/generic/hash_set.h>

#include <algorithm>

namespace NYT::NFlow {
namespace {

////////////////////////////////////////////////////////////////////////////////

std::string NormalizeColumnName(TStringBuf name)
{
    auto normalizedName = AsciiStringToLower(name);
    std::erase(normalizedName, '_');
    return normalizedName;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

THashMap<std::string, std::string> MatchTableKeyColumnNames(
    const NTableClient::TTableSchema& flowKeySchema,
    const NTableClient::TTableSchema& tableSchema)
{
    auto tableKeyColumnNames = tableSchema.GetKeyColumnNames();
    THashMap<std::string, std::string> tableNameByNormalizedName;
    for (const auto& name : tableKeyColumnNames) {
        auto normalizedName = NormalizeColumnName(name);
        THROW_ERROR_EXCEPTION_UNLESS(
            tableNameByNormalizedName.emplace(normalizedName, name).second,
            "Table key columns have ambiguous normalized name %Qv",
            normalizedName);
    }

    THashSet<std::string> matchedTableColumnNames;
    THashMap<std::string, std::string> names;
    for (const auto& column : flowKeySchema.Columns()) {
        auto it = tableNameByNormalizedName.find(NormalizeColumnName(column.Name()));
        THROW_ERROR_EXCEPTION_UNLESS(
            it != tableNameByNormalizedName.end(),
            "Flow key column %Qv does not match a table key column",
            column.Name());
        THROW_ERROR_EXCEPTION_UNLESS(
            matchedTableColumnNames.insert(it->second).second,
            "Multiple Flow columns match table key column %Qv",
            it->second);
        names.emplace(column.Name(), it->second);
    }
    for (const auto& name : tableKeyColumnNames) {
        THROW_ERROR_EXCEPTION_UNLESS(
            matchedTableColumnNames.contains(name),
            "Table key column %Qv is missing in provided Flow key schema %v",
            name,
            flowKeySchema);
    }
    return names;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
