#include "table.h"

#include "host.h"
#include "table_schema_cache.h"
#include "query_context.h"

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/tablet_client/table_mount_cache.h>

#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/ytree/node.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>
#include <yt/yt/ytlib/table_client/table_ypath_proxy.h>

namespace NYT::NClickHouseServer {

using namespace NYPath;
using namespace NLogging;
using namespace NObjectClient;
using namespace NYTree;
using namespace NTableClient;
using namespace NTabletClient;
using namespace NConcurrency;
using namespace NApi;
using namespace NStatisticPath;

////////////////////////////////////////////////////////////////////////////////

namespace {

void FetchTableSchemasForCluster(
    TQueryContext* queryContext,
    const std::vector<TTablePtr>& tables,
    const std::optional<std::string>& cluster)
{
    auto client = queryContext->Client(cluster);
    // TableSchemaCache may be not configured.
    auto tableSchemaCache = cluster
        ? queryContext->Host->GetTableSchemaCache(client->GetNativeConnection())
        : queryContext->Host->GetTableSchemaCache();

    THashMap<TObjectId, std::vector<TTablePtr>> schemaIdToTables;
    for (const auto& table : tables) {
        schemaIdToTables[table->SchemaId].push_back(table);
    }

    THashMap<TCellTag, std::vector<TObjectId>> cellTagToSchemaIds;
    // Iterate over schemaIds and filter those that are not in the cache and must be additionally fetched.
    // Group missed schemaIds by externall cell of table.
    for (auto& [schemaId, tablesWithIdenticalSchema] : schemaIdToTables) {
        auto schema = tableSchemaCache ? tableSchemaCache->Get(schemaId) : nullptr;
        if (!schema) {
            const auto& table = schemaIdToTables[schemaId].front();
            cellTagToSchemaIds[table->ExternalCellTag].push_back(schemaId);
            continue;
        }

        for (const auto& table : tablesWithIdenticalSchema) {
            table->Schema = schema;
        }
    }

    std::vector<TFuture<TObjectServiceProxy::TRspExecuteBatchPtr>> asyncResults;
    asyncResults.reserve(cellTagToSchemaIds.size());
    for (const auto& [cellTag, cellSchemaIds] : cellTagToSchemaIds) {
        auto proxy = CreateObjectServiceReadProxy(client, NApi::EMasterChannelKind::Follower, cellTag);
        auto batchReq = proxy.ExecuteBatch();

        // NB: Schemas can be accessed by ID without the use of transactions, thus no need to specify one here.
        for (const auto& schemaId : cellSchemaIds) {
            auto req = TTableYPathProxy::Get(FromObjectId(schemaId));
            const auto& table = schemaIdToTables[schemaId].front();
            AddCellTagToSyncWith(req, table->ObjectId);

            req->Tag() = schemaId;
            batchReq->AddRequest(req);
        }

        asyncResults.push_back(batchReq->Invoke());
    }

    auto checkError = [] (const auto& error) {
        THROW_ERROR_EXCEPTION_IF_FAILED(error, "Error fetching table schemas");
    };

    auto result = WaitFor(AllSucceeded(asyncResults));
    checkError(result);

    for (const auto& batchRsp : result.Value()) {
        checkError(GetCumulativeError(batchRsp));
        for (const auto& rspOrError : batchRsp->GetResponses<TTableYPathProxy::TRspGet>()) {
            const auto& rsp = rspOrError.Value();
            auto ysonSchema = NYson::TYsonString(rsp->value());
            auto schemaId = std::any_cast<TObjectId>(rsp->Tag());
            auto schema = ConvertTo<TTableSchemaPtr>(ysonSchema);
            for (const auto& table : schemaIdToTables[schemaId]) {
                table->Schema = schema;
            }

            if (tableSchemaCache) {
                tableSchemaCache->Insert(schemaId, std::move(schema));
            }
        }
    }

    for (const auto& table : tables) {
        table->Comparator = table->Schema->ToComparator();
    }
}

void FetchTableSchemas(TQueryContext* queryContext, const std::vector<TTablePtr>& tables)
{
    auto timerGuard = queryContext->CreateStatisticsTimerGuard("/fetch_table_schemas"_SP);

    THashMap<std::optional<std::string>, std::vector<TTablePtr>> clusterToTables;
    for (const auto& table : tables) {
        clusterToTables[table->Path.GetCluster()].push_back(table);
    }
    for (const auto& [cluster, clusterTables] : clusterToTables) {
        FetchTableSchemasForCluster(queryContext, clusterTables, cluster);
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

DEFINE_REFCOUNTED_TYPE(TTable)

TTable::TTable(TRichYPath path, const IAttributeDictionaryPtr& attributes)
    : TUserObject(std::move(path))
{
    ObjectId = attributes->Get<TObjectId>("id");
    Type = TypeFromId(ObjectId);
    Dynamic = attributes->Get<bool>("dynamic", false);
    EnableDynamicStoreRead = attributes->Get<bool>("enable_dynamic_store_read", false);
    ExternalCellTag = attributes->Get<bool>("external")
        ? attributes->Get<TCellTag>("external_cell_tag")
        : CellTagFromId(ObjectId);
    ChunkCount = attributes->Get<i64>("chunk_count", 0);
    Revision = attributes->Get<NHydra::TRevision>("revision");
    ContentRevision = attributes->Get<NHydra::TRevision>("content_revision", Revision);
    if (auto chunkMergerInfo = attributes->Find<INodePtr>("chunk_merger_info")) {
        ChunkMergerRevision = chunkMergerInfo->AsMap()->FindChildValue<i64>("revision").value_or(0);
    }
    RowCount = attributes->Find<i64>("row_count");

    SchemaId = attributes->Get<TObjectId>("schema_id", NullObjectId);
    Schema = attributes->Find<TTableSchemaPtr>("schema");
    if (Schema) {
        Comparator = Schema->ToComparator();
    }
}

bool TTable::IsSortedDynamic() const
{
    return Dynamic && Schema->IsSorted();
}

bool TTable::IsOrderedDynamic() const
{
    return Dynamic && !Schema->IsSorted();
}

TError TTable::CheckDynamicStoreRead() const
{
    if (!Dynamic || EnableDynamicStoreRead) {
        return {};
    }

    return TError(
        "Dynamic store read for table %v is disabled. "
        "Set the \"enable_dynamic_store_read\" attribute to true and remount the table. "
        "To read only flushed data, set chyt.dynamic_table.enable_dynamic_store_read = 0",
        Path.GetPath());
}

void FormatValue(TStringBuilderBase* builder, const TTablePtr& table, TStringBuf spec)
{
    FormatValue(builder, table->Path, spec);
}

void ValidateTablePathForModification(const TRichYPath& path)
{
    if (path.GetCluster()) {
        THROW_ERROR_EXCEPTION("Cross-cluster tables are supported only in SELECT queries")
            .With("cluster", *path.GetCluster())
            .With("path", path.GetPath());
    }
}

////////////////////////////////////////////////////////////////////////////////

void RemoveIncompatibleSortOrder(TTablePtr& table)
{
    const auto& schema = table->Schema;

    auto hasIncompatibleSortOrder = [] (const TColumnSchema& column) -> bool {
        if (column.SortOrder()) {
            // We convert 'any' values to yson-strings, so sort order is broken.
            if (*column.LogicalType() == *OptionalLogicalType(SimpleLogicalType(ESimpleLogicalValueType::Any))) {
                return true;
            }
        }
        return false;
    };

    bool foundIncompatibleSortOrder = false;
    for (const auto& column : schema->Columns()) {
        if (hasIncompatibleSortOrder(column)) {
            foundIncompatibleSortOrder = true;
            break;
        }
    }

    // Fast path.
    if (!foundIncompatibleSortOrder) {
        return;
    }

    auto columns = schema->Columns();
    foundIncompatibleSortOrder = false;

    for (auto& column : columns) {
        if (hasIncompatibleSortOrder(column)) {
            foundIncompatibleSortOrder = true;
        }
        // Delete sort order from all columns after incompatible one.
        if (foundIncompatibleSortOrder) {
            column.SetSortOrder(std::nullopt);
        }
    }

    table->Schema = New<TTableSchema>(std::move(columns), schema->IsStrict(), /* uniqueKeys*/ false);
    table->Comparator = table->Schema->ToComparator();
}

////////////////////////////////////////////////////////////////////////////////

std::vector<TTablePtr> FetchTables(
    TQueryContext* queryContext,
    const std::vector<TRichYPath>& richPaths,
    bool skipUnsuitableNodes,
    bool ignoreFetchErrors,
    bool enableDynamicStoreRead,
    TLogger logger)
{
    const auto& Logger = logger;

    YT_TLOG_INFO("Fetching tables")
        .With("PathCount", richPaths.size());

    std::vector<TErrorOr<IAttributeDictionaryPtr>> attributesOrErrors(richPaths.size());
    THashMap<std::optional<std::string>, std::vector<int>> clusterToPathIndices;
    for (const auto& [index, path] : SEnumerate(richPaths)) {
        clusterToPathIndices[path.GetCluster()].push_back(index);
    }
    for (const auto& [cluster, indices] : clusterToPathIndices) {
        std::vector<TYPath> paths;
        paths.reserve(indices.size());
        for (int index : indices) {
            paths.push_back(richPaths[index].GetPath());
        }
        auto clusterAttributes = cluster
            ? queryContext->GetObjectAttributesSnapshot(paths, *cluster)
            : queryContext->GetObjectAttributesSnapshot(paths);
        YT_VERIFY(clusterAttributes.size() == indices.size());
        for (const auto& [resultIndex, pathIndex] : SEnumerate(indices)) {
            attributesOrErrors[pathIndex] = std::move(clusterAttributes[resultIndex]);
        }
    }

    int dynamicTableCount = 0;

    std::vector<TTablePtr> tables;
    std::vector<TError> errors;
    std::vector<TError> unsuitableErrors;
    for (int index = 0; index < static_cast<int>(richPaths.size()); ++index) {
        const auto& path = richPaths[index];
        const auto& attributesOrError = attributesOrErrors[index];

        if (attributesOrError.FindMatching(NYTree::EErrorCode::ResolveError)) {
            unsuitableErrors.emplace_back(std::move(attributesOrError).Wrap());
            YT_TLOG_DEBUG("Skip unresolved table path")
                .With("Path", path);
            continue;
        }

        if (!attributesOrError.IsOK()) {
            errors.push_back(TError("Error fetching table %v", path)
                .With(std::move(attributesOrError).Wrap())
                .With("path", path));
            continue;
        }

        const auto& attributes = attributesOrError.Value();
        auto type = attributes->Get<EObjectType>("type", EObjectType::Null);
        static THashSet<EObjectType> allowedTypes = {EObjectType::Table};
        if (!allowedTypes.contains(type)) {
            unsuitableErrors.push_back(TError("Path %v does not correspond to a table; expected one of types %Qlv, actual type %Qlv",
                path,
                allowedTypes,
                type));
            YT_TLOG_DEBUG("Skip path because it's not a table")
                .With("Path", path);
            continue;
        }

        auto table = New<TTable>(path, attributes);
        if (enableDynamicStoreRead) {
            if (auto error = table->CheckDynamicStoreRead(); !error.IsOK()) {
                unsuitableErrors.push_back(std::move(error));
                YT_TLOG_DEBUG("Skip table because it has disabled dynamic store read when required")
                    .With("Path", path);
                continue;
            }
        }

        if (table->Dynamic) {
            ++dynamicTableCount;
        }

        if (auto cluster = path.GetCluster()) {
            const auto& locks = GetOrCrash(queryContext->RemoteSnapshotLocks, *cluster);
            if (auto it = locks.find(path.GetPath()); it != locks.end()) {
                table->ExternalTransactionId = it->second.ExternalTransactionId;
            }
        } else if (auto it = queryContext->SnapshotLocks.find(path.GetPath()); it != queryContext->SnapshotLocks.end()) {
            table->ExternalTransactionId = it->second.ExternalTransactionId;
        }
        tables.push_back(std::move(table));
    }

    if (ignoreFetchErrors) {
        errors.clear();
    }

    if (!skipUnsuitableNodes) {
        std::move(unsuitableErrors.begin(), unsuitableErrors.end(), std::back_inserter(errors));
        unsuitableErrors.clear();
    }

    auto throwOnErrors = [&] {
        if (!errors.empty()) {
            // CH drops the error below, so log it.
            auto error = TError("Table fetching failed")
                .With(errors);
            YT_TLOG_DEBUG("Table fetching failed")
                .With(error);
            THROW_ERROR error;
        }
    };

    throwOnErrors();

    YT_TLOG_INFO("Tables fetched")
        .With("SkippedCount", richPaths.size() - tables.size());

    if (queryContext->Host->GetConfig()->EnableSchemaIdFetching) {
        FetchTableSchemas(queryContext, tables);
        YT_TLOG_INFO("Table schemas fetched");
    }

    if (dynamicTableCount) {
        // Let's fetch table mount infos.
        YT_TLOG_INFO("Fetching table mount infos")
            .With("TableCount", dynamicTableCount);

        THashMap<std::optional<std::string>, std::vector<TTablePtr>> clusterToTables;
        for (const auto& table : tables) {
            if (table->Dynamic) {
                clusterToTables[table->Path.GetCluster()].push_back(table);
            }
        }

        std::vector<TFuture<void>> asyncResults;
        for (const auto& [cluster, clusterTables] : clusterToTables) {
            const auto& tableMountCache = queryContext->Client(cluster)
                ->GetNativeConnection()
                ->GetTableMountCache();
            for (const auto& table : clusterTables) {
                asyncResults.emplace_back(tableMountCache->GetTableInfo(table->GetPath())
                    .Apply(BIND([table] (const TErrorOr<TTableMountInfoPtr>& errorOrMountInfo) {
                        table->TableMountInfo = errorOrMountInfo.ValueOrThrow();
                    })));
            }
        }
        errors = WaitFor(AllSet(asyncResults))
            .ValueOrThrow();
        auto it = std::remove_if(errors.begin(), errors.end(), [] (TError error) { return error.IsOK(); });
        errors.erase(it, errors.end());
        YT_TLOG_INFO("Table mount infos fetched");
    }

    throwOnErrors();

    for (auto& table : tables) {
        RemoveIncompatibleSortOrder(table);
    }

    for (const auto& table : tables) {
        YT_TLOG_TRACE("Fetched table")
            .With("Path", table->Path)
            .With("Revision", table->Revision)
            .With("Columns", MakeShrunkFormattableView(table->Schema->GetColumnNames(), TDefaultFormatter(), 5));
    }

    return tables;
}

std::vector<TTablePtr> FetchTablesSoft(
    TQueryContext* queryContext,
    const std::vector<TRichYPath>& richPaths,
    bool skipUnsuitableNodes,
    bool enableDynamicStoreRead,
    TLogger logger)
{
    return FetchTables(
        queryContext,
        richPaths,
        skipUnsuitableNodes,
        /*ignoreFetchErrors*/ false,
        enableDynamicStoreRead,
        logger);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
