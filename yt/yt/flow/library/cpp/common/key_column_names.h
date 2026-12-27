#pragma once

#include <yt/yt/client/table_client/public.h>

#include <util/generic/hash.h>

#include <string>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

// Matches every Flow key column to a unique physical table key column,
// ignoring ASCII case and underscores.
THashMap<std::string, std::string> MatchTableKeyColumnNames(
    const NTableClient::TTableSchema& flowKeySchema,
    const NTableClient::TTableSchema& tableSchema);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
