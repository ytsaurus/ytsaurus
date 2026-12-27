#include "external_state_manager.h"

#include "select_literals.h"

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/rowset.h>

#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/client/transaction_client/public.h>

#include <yt/yt/library/query/base/ast.h>

#include <util/string/join.h>

namespace NYT::NFlow {

using namespace NApi;
using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

TFuture<TListStateKeysResult> SelectStateKeys(
    const TTableSchemaPtr& keySchema,
    const IClientBasePtr& client,
    const NYPath::TYPath& path,
    const std::optional<TKey>& lowerKey,
    const std::optional<TKey>& upperKey,
    const std::optional<TKey>& offsetExclusive,
    i64 limit,
    const std::optional<TTimestampFilter>& timeFilter,
    const TTableSchemaPtr& tableSchema)
{
    auto keyColumns = FormatSelectColumnNames(keySchema->Columns());
    auto selectedColumns = keyColumns;
    if (timeFilter) {
        ValidateTimestampFilterColumn(*timeFilter, *tableSchema);
        if (!selectedColumns.empty()) {
            selectedColumns += ',';
        }
        selectedColumns += NQueryClient::NAst::FormatId(timeFilter->Column);
    }

    TSelectPlaceholders placeholders;
    std::vector<std::string> conditions;
    // Min/Max sentinels carry no real bound — skip them so the SELECT builder
    // doesn't try to bind them as values.
    if (lowerKey && *lowerKey != MinKey()) {
        conditions.push_back(placeholders.BindKeyBound(*keySchema, ">=", "lower", *lowerKey));
    }
    if (upperKey && *upperKey != MaxKey()) {
        conditions.push_back(placeholders.BindKeyBound(*keySchema, "<", "upper", *upperKey));
    }
    if (offsetExclusive) {
        conditions.push_back(placeholders.BindKeyBound(*keySchema, ">", "offset", *offsetExclusive));
    }

    std::string where;
    if (!conditions.empty()) {
        where = Format(" WHERE %v", JoinSeq(" AND ", conditions));
    }
    auto query = Format("%v FROM [%v]%v ORDER BY %v LIMIT %v",
        selectedColumns,
        path,
        where,
        keyColumns,
        placeholders.Bind("limit", MakeUnversionedInt64Value(limit)));

    TSelectRowsOptions options;
    options.Timestamp = NTransactionClient::SyncLastCommittedTimestamp;
    options.PlaceholderValues = placeholders.Build();
    return client->SelectRows(query, options)
        .AsUnique()
        .Apply(BIND([keySchema, limit, timeFilter] (TSelectRowsResult&& result) {
            TListStateKeysResult listed;
            const auto& rowset = result.Rowset;
            const auto& resultSchema = rowset->GetSchema();
            std::vector<int> resultColumnIds;
            resultColumnIds.reserve(keySchema->GetColumnCount());
            for (const auto& column : keySchema->Columns()) {
                resultColumnIds.push_back(resultSchema->GetColumnIndexOrThrow(column.Name()));
            }
            const auto timestampId = timeFilter ? resultSchema->GetColumnIndexOrThrow(timeFilter->Column) : -1;
            auto rows = rowset->GetRows();
            listed.Keys.reserve(rows.Size());
            i64 scanned = 0;
            for (const auto& row : rows) {
                TUnversionedOwningRowBuilder builder(keySchema->GetColumnCount());
                for (int i = 0; i < keySchema->GetColumnCount(); ++i) {
                    auto value = row[resultColumnIds[i]];
                    if (value.Type == EValueType::Null && keySchema->Columns()[i].Required()) {
                        THROW_ERROR_EXCEPTION("A table row holds null in a required computation key column")
                            .With("column_name", keySchema->Columns()[i].Name());
                    }
                    value.Id = i;
                    builder.AddValue(value);
                }
                TKey key(TKey::TUnderlying(builder.FinishRow()));
                if (++scanned == limit) {
                    listed.OffsetExclusive = key;
                    listed.LastScannedKey = key;
                }
                if (!timeFilter || MatchesTimestampFilter(row[timestampId], *timeFilter)) {
                    listed.Keys.push_back(std::move(key));
                }
            }
            return listed;
        }));
}

////////////////////////////////////////////////////////////////////////////////

void IExternalStateManager::TParametersBase::Register(TRegistrar /*registrar*/)
{ }

void IExternalStateManager::TDynamicParametersBase::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

TFuture<IExternalStateManager::TListResult> IExternalStateManager::List(TFilter /*filter*/, i64 /*limit*/, std::optional<TKey> /*offsetExclusive*/)
{
    return MakeFuture<IExternalStateManager::TListResult>(TError("List is not implemented")
            .With("type", TypeName(*this)));
}

ICompanionStateAdapterPtr IExternalStateManager::CreateCompanionAdapter(TStateName /*stateName*/)
{
    return nullptr;
}

////////////////////////////////////////////////////////////////////////////////

void IExternalStateJoiner::TParametersBase::Register(TRegistrar /*registrar*/)
{ }

void IExternalStateJoiner::TDynamicParametersBase::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

bool IExternalStateJoiner::IsVisitorDriven() const
{
    return false;
}

////////////////////////////////////////////////////////////////////////////////

TFuture<IExternalStateJoiner::TListResult> IExternalStateJoiner::List(TFilter /*filter*/, i64 /*limit*/, std::optional<TKey> /*offsetExclusive*/)
{
    return MakeFuture<IExternalStateJoiner::TListResult>(TError("List is not implemented")
            .With("type", TypeName(*this)));
}

void IExternalStateJoiner::RetainListed(const TKeyRange& /*range*/, const std::set<TKey>& /*visitKeys*/)
{ }

ICompanionStateAdapterPtr IExternalStateJoiner::CreateCompanionAdapter(TStateName /*stateName*/)
{
    return nullptr;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
