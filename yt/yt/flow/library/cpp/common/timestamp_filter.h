#pragma once

#include "public.h"

#include <yt/yt/client/api/public.h>

#include <yt/yt/client/table_client/public.h>

#include <yt/yt/core/actions/future.h>

#include <optional>
#include <string>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

struct TTimestampFilter
{
    std::string Column;
    // Inclusive bound in column units. An absent bound matches every integer timestamp.
    std::optional<ui64> UpperBound;
};

ui32 GetTimestampUnitsPerSecond(ETimestampFormat format);

std::optional<TTimestampFilter> BuildTimestampFilter(
    const TExternalStateTimestampSpecPtr& spec,
    std::optional<TSystemTimestamp> upperBound);

void ValidateTimestampFilterColumn(
    const TTimestampFilter& filter,
    const NTableClient::TTableSchema& schema);

void ValidateTimestampFilterSchema(
    const TExternalStateTimestampSpecPtr& spec,
    const NApi::IClientBasePtr& client,
    const std::string& path,
    TFuture<NTableClient::TTableSchemaPtr>* cachedSchema);

bool MatchesTimestampFilter(
    const NTableClient::TUnversionedValue& value,
    const TTimestampFilter& filter);

//! With |cachedSchema|, stores the result of a single request, including errors.
TFuture<NTableClient::TTableSchemaPtr> GetOrFetchListingSchema(
    const NApi::IClientBasePtr& client,
    const std::string& path,
    TFuture<NTableClient::TTableSchemaPtr>* cachedSchema);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
