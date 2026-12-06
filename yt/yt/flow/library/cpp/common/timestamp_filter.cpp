#include "timestamp_filter.h"

#include "select_literals.h"
#include "spec.h"

#include <yt/yt/flow/library/cpp/misc/retryable_client.h>

#include <yt/yt/client/api/client.h>

#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/library/query/base/ast.h>

#include <yt/yt/core/concurrency/scheduler.h>

#include <yt/yt/core/ytree/convert.h>

#include <limits>

namespace NYT::NFlow {

using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

std::optional<TTimestampFilter> BuildTimestampFilter(
    const TExternalStateTimestampSpecPtr& spec,
    std::optional<TSystemTimestamp> upperBound)
{
    if (!upperBound) {
        return std::nullopt;
    }
    THROW_ERROR_EXCEPTION_IF(!spec, "Time-filtered state listing requires a timestamp specification");

    ui64 multiplier = 0;
    switch (spec->Format) {
        case ETimestampFormat::Seconds:
            multiplier = 1;
            break;
        case ETimestampFormat::MilliSeconds:
            multiplier = 1000;
            break;
        default:
            THROW_ERROR_EXCEPTION("Unsupported state timestamp format %Qlv",
                spec->Format);
    }
    TTimestampFilter filter{.Column = spec->Column};
    auto seconds = upperBound->Underlying();
    if (seconds < std::numeric_limits<ui64>::max() / multiplier) {
        // Include every timestamp that rounds down to the last matching second.
        filter.UpperBound = (seconds + 1) * multiplier - 1;
    }
    return filter;
}

EValueType ValidateTimestampFilterColumn(const TTimestampFilter& filter, const TTableSchema& schema)
{
    const auto& column = schema.GetColumnOrThrow(filter.Column);
    if (column.SortOrder()) {
        THROW_ERROR_EXCEPTION("State timestamp column %Qv must be a value column",
            filter.Column);
    }
    auto type = column.GetWireType();
    if (type != EValueType::Int64 && type != EValueType::Uint64) {
        THROW_ERROR_EXCEPTION("State timestamp column %Qv must have an integer type, got %Qlv",
            filter.Column,
            type);
    }
    return type;
}

void ValidateTimestampFilterSchema(
    const TExternalStateTimestampSpecPtr& spec,
    const NApi::IClientBasePtr& client,
    const std::string& path,
    TFuture<TTableSchemaPtr>* cachedSchema)
{
    THROW_ERROR_EXCEPTION_IF(!spec, "Time-filtered state listing requires a timestamp specification");
    auto schema = NConcurrency::WaitFor(GetOrFetchListingSchema(client, path, cachedSchema))
        .ValueOrThrow();
    ValidateTimestampFilterColumn({.Column = spec->Column}, *schema);
}

bool MatchesTimestampFilter(const TUnversionedValue& value, const TTimestampFilter& filter)
{
    switch (value.Type) {
        case EValueType::Null:
            return true;
        case EValueType::Int64:
            return !filter.UpperBound || value.Data.Int64 < 0 || static_cast<ui64>(value.Data.Int64) <= *filter.UpperBound;
        case EValueType::Uint64:
            return !filter.UpperBound || value.Data.Uint64 <= *filter.UpperBound;
        default:
            THROW_ERROR_EXCEPTION("State timestamp column %Qv must contain an integer, got %Qlv",
                filter.Column,
                value.Type);
    }
}

std::string BuildTimestampFilterPredicate(
    const TTimestampFilter& filter,
    const TTableSchema& schema,
    TSelectPlaceholders* placeholders)
{
    auto type = ValidateTimestampFilterColumn(filter, schema);
    if (!filter.UpperBound ||
        (type == EValueType::Int64 && *filter.UpperBound > static_cast<ui64>(std::numeric_limits<i64>::max())))
    {
        return "true";
    }
    auto value = type == EValueType::Int64
        ? MakeUnversionedInt64Value(static_cast<i64>(*filter.UpperBound))
        : MakeUnversionedUint64Value(*filter.UpperBound);
    auto column = NQueryClient::NAst::FormatId(filter.Column);
    return Format("(is_null(%v) or %v <= %v)", column, column, placeholders->Bind("time_filter_bound", value));
}

TFuture<TTableSchemaPtr> GetOrFetchListingSchema(
    const NApi::IClientBasePtr& client,
    const std::string& path,
    TFuture<TTableSchemaPtr>* cachedSchema)
{
    if (cachedSchema && *cachedSchema) {
        return *cachedSchema;
    }
    auto schemaClient = client;
    if (auto retryable = DynamicPointerCast<IRetryableClient>(client); cachedSchema && retryable) {
        schemaClient = retryable->GetUnderlyingClient();
    }
    auto schema = schemaClient->GetNode(path + "/@schema").Apply(BIND([] (const NYson::TYsonString& yson) {
        return NYTree::ConvertTo<TTableSchemaPtr>(yson);
    }));
    if (cachedSchema) {
        *cachedSchema = schema;
    }
    return schema;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
