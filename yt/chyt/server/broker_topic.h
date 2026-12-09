#pragma once

#include "private.h"

#include <Interpreters/Context_fwd.h>

#include <Storages/IStorage_fwd.h>

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

inline constexpr auto BrokerTopicEngineName = "BrokerTopic";

void RegisterStorageBrokerTopic(DB::StorageFactory& factory);

DB::StoragePtr CreateStorageBrokerTable(
    const DB::StorageID& storageId,
    const DB::ASTCreateQuery& createQuery,
    DB::ContextPtr context);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
