#pragma once

#include "private.h"

#include <yt/yt/client/object_client/public.h>

#include <Interpreters/Context_fwd.h>

#include <Parsers/IAST_fwd.h>

#include <Storages/IStorage_fwd.h>

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

inline constexpr auto BrokerTopicEngineName = "BrokerTopic";

struct TBrokerReadRange
{
    int PartitionIndex = 0;
    i64 StartOffset = 0;
    i64 EndOffset = 0;
};

struct TPersistedBrokerTableSource
{
    NObjectClient::TObjectId ObjectId;
    std::string SourceIdentity;
};

void RegisterStorageBrokerTopic(DB::StorageFactory& factory);

DB::StoragePtr CreateStorageBrokerTable(
    const DB::StorageID& storageId,
    const DB::ASTCreateQuery& createQuery,
    NObjectClient::TObjectId objectId,
    DB::ContextPtr context);

std::optional<TPersistedBrokerTableSource> TryGetPersistedBrokerTableSource(const DB::StoragePtr& storage);

DB::ASTPtr BuildBrokerTopicRangeTableFunction(
    const DB::StorageID& storageId,
    NObjectClient::TObjectId objectId,
    const std::string& sourceIdentity,
    const TBrokerReadRange& range);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
