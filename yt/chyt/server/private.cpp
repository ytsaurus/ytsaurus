#include "private.h"

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

const std::string CacheUserName("yt-clickhouse-cache");
const std::string ChytSqlObjectsUserName("chyt-sql-objects");
const std::string DictionariesUserName("yt-clickhouse-dictionaries");
const std::string InternalRemoteUserName("$remote");
const std::string InternalClusterName("chyt");
const std::vector<std::string> TableAttributesToFetch{
    "id",
    "type",
    "dynamic",
    "chunk_count",
    "external",
    "external_cell_tag",
    "revision",
    "content_revision",
    "chunk_merger_info",
    "boundary_keys",
    "enable_dynamic_store_read",
    "chyt_banned",
    "row_count",
};
const std::string TableSchemaAttribute("schema");
const std::string TableSchemaIdAttribute("schema_id");

const std::string ParamTransactionId("_yt_transaction_id");

const std::string LowCardinalityTag("$low_cardinality");
const std::string TzAsTupleTag("$tz_as_tuple");

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
