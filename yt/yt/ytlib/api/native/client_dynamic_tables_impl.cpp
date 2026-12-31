#include "backup_session.h"
#include "chaos_helpers.h"
#include "client_impl.h"
#include "config.h"
#include "connection.h"
#include "helpers.h"
#include "pick_replica_session.h"
#include "private.h"
#include "sticky_mount_cache.h"
#include "tablet_helpers.h"
#include "transaction.h"
#include "two_phase_table_operation.h"
#include "type_handler.h"

#include <yt/yt/ytlib/cell_master_client/cell_directory.h>

#include <yt/yt/ytlib/chaos_client/banned_replica_tracker.h>
#include <yt/yt/ytlib/chaos_client/chaos_lease_serialization.h>
#include <yt/yt/ytlib/chaos_client/chaos_master_service_proxy.h>
#include <yt/yt/ytlib/chaos_client/chaos_node_service_proxy.h>
#include <yt/yt/ytlib/chaos_client/chaos_residency_cache.h>
#include <yt/yt/ytlib/chaos_client/coordinator_service_proxy.h>
#include <yt/yt/ytlib/chaos_client/master_cache_channel.h>

#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/chunk_client/chunk_meta_fetcher.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_options.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_statistics.h>
#include <yt/yt/ytlib/chunk_client/chunk_spec_fetcher.h>
#include <yt/yt/ytlib/chunk_client/data_slice.h>
#include <yt/yt/ytlib/chunk_client/helpers.h>
#include <yt/yt/ytlib/chunk_client/input_chunk.h>

#include <yt/yt/ytlib/cypress_client/cypress_ypath_proxy.h>
#include <yt/yt/ytlib/cypress_client/rpc_helpers.h>

#include <yt/yt/ytlib/dynamic_table_access_log/access_logger.h>

#include <yt/yt/ytlib/hive/cell_directory.h>
#include <yt/yt/ytlib/hive/cluster_directory.h>

#include <yt/yt/ytlib/hydra/config.h>

#include <yt/yt/ytlib/misc/memory_usage_tracker.h>

#include <yt/yt/ytlib/node_tracker_client/channel.h>
#include <yt/yt/ytlib/node_tracker_client/node_addresses_provider.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/ytlib/query_client/executor.h>
#include <yt/yt/ytlib/query_client/explain.h>
#include <yt/yt/ytlib/query_client/functions_cache.h>
#include <yt/yt/ytlib/query_client/query_service_proxy.h>

#include <yt/yt/ytlib/queue_client/registration_manager.h>

#include <yt/yt/ytlib/queue_client/records/queue_producer_session.record.h>

#include <yt/yt/ytlib/security_client/permission_cache.h>
#include <yt/yt/ytlib/security_client/query_pool_permission_cache.h>

#include <yt/yt/ytlib/table_client/chunk_slice_fetcher.h>
#include <yt/yt/ytlib/table_client/chunk_slice_size_fetcher.h>
#include <yt/yt/ytlib/table_client/helpers.h>
#include <yt/yt/ytlib/table_client/samples_fetcher.h>
#include <yt/yt/ytlib/table_client/schema.h>

#include <yt/yt/ytlib/tablet_client/pivot_keys_picker.h>
#include <yt/yt/ytlib/tablet_client/tablet_cell_bundle_ypath_proxy.h>
#include <yt/yt/ytlib/tablet_client/tablet_service_proxy.h>
#include <yt/yt/ytlib/tablet_client/tablet_ypath_proxy.h>

#include <yt/yt/ytlib/transaction_client/action.h>
#include <yt/yt/ytlib/transaction_client/helpers.h>

#include <yt/yt/client/api/chaos_lease.h>

#include <yt/yt/client/chaos_client/chaos_lease.h>
#include <yt/yt/client/chaos_client/chaos_lease_cache.h>
#include <yt/yt/client/chaos_client/helpers.h>
#include <yt/yt/client/chaos_client/replication_card.h>
#include <yt/yt/client/chaos_client/replication_card_cache.h>
#include <yt/yt/client/chaos_client/replication_card_serialization.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/queue_client/consumer_client.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/record_helpers.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/timestamped_schema_helpers.h>
#include <yt/yt/client/table_client/unversioned_row.h>
#include <yt/yt/client/table_client/versioned_io_options.h>
#include <yt/yt/client/table_client/wire_protocol.h>

#include <yt/yt/client/tablet_client/helpers.h>
#include <yt/yt/client/tablet_client/table_mount_cache.h>

#include <yt/yt/client/transaction_client/helpers.h>
#include <yt/yt/client/transaction_client/timestamp_provider.h>

#include <yt/yt/core/concurrency/action_queue.h>

#include <yt/yt/core/misc/configurable_singleton_def.h>
#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

#include <yt/yt/core/ytree/ypath_client.h>

#include <yt/yt/library/heavy_schema_validation/schema_validation.h>

#include <yt/yt/library/query/base/expr_builder_base.h>
#include <yt/yt/library/query/base/functions.h>
#include <yt/yt/library/query/base/query_helpers.h>
#include <yt/yt/library/query/base/query_preparer.h>

#include <yt/yt/library/query/engine_api/column_evaluator.h>
#include <yt/yt/library/query/engine_api/new_range_inferrer.h>
#include <yt/yt/library/query/engine_api/query_engine_config.h>

#include <yt/yt/library/query/secondary_index/transform.h>

#include <yt/yt_proto/yt/client/table_chunk_format/proto/wire_protocol.pb.h>

#include <library/cpp/int128/int128.h>

#include <library/cpp/yt/misc/range_formatters.h>

#include <util/random/random.h>

namespace NYT::NApi::NNative {
namespace {

////////////////////////////////////////////////////////////////////////////////

using namespace NChaosClient;
using namespace NChunkClient;
using namespace NCodegen;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NHiveClient;
using namespace NHydra;
using namespace NNodeTrackerClient;
using namespace NLogging;
using namespace NObjectClient;
using namespace NProfiling;
using namespace NQueryClient;
using namespace NQueueClient;
using namespace NRpc;
using namespace NTableClient;
using namespace NTabletClient;
using namespace NTransactionClient;
using namespace NYPath;
using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

constexpr i64 MinPullDataSize = 1_KB;
constexpr size_t ExplainQueryMemoryLimit = 3_GB;

////////////////////////////////////////////////////////////////////////////////

constexpr TSchemaUpdateEnabledFeatures SchemaUpdateEnabledFeatures{
    .EnableStaticTableDropColumn = true,
    .EnableDynamicTableDropColumn = true,
    .EnableStaticTableStructFieldRenaming = true,
    .EnableDynamicTableStructFieldRenaming = true,
    .EnableStaticTableStructFieldRemoval = true,
    .EnableDynamicTableStructFieldRemoval = true,
};

////////////////////////////////////////////////////////////////////////////////

template <CTwoPhaseTableRequest TRequest>
auto CreateTwoPhaseTableOperationRequest(
    const TObjectServiceProxy& proxy,
    const TYPath& path,
    TRequest request)
{
    auto rpcRequest = [&] {
        if constexpr (std::same_as<TRequest, NTabletClient::NProto::TReqMount>) {
            return proxy.Mount();
        } else if constexpr (std::same_as<TRequest, NTabletClient::NProto::TReqUnmount>) {
            return proxy.Unmount();
        } else if constexpr (std::same_as<TRequest, NTabletClient::NProto::TReqRemount>) {
            return proxy.Remount();
        } else if constexpr (std::same_as<TRequest, NTabletClient::NProto::TReqFreeze>) {
            return proxy.Freeze();
        } else if constexpr (std::same_as<TRequest, NTabletClient::NProto::TReqUnfreeze>) {
            return proxy.Unfreeze();
        } else if constexpr (std::same_as<TRequest, NTabletClient::NProto::TReqReshard>) {
            return proxy.Reshard();
        } else if constexpr (std::same_as<TRequest, NTabletClient::NProto::TReqTwoPhaseAlter>) {
            return proxy.TwoPhaseAlter();
        } else {
            static_assert(false, "Unsupported two-phase table operation request");
        }
    }();

    rpcRequest->Swap(&request);
    SetRequestTargetYPath(&rpcRequest->Header(), path);
    return rpcRequest;
}

TColumnFilter RemapColumnFilter(
    const TColumnFilter& columnFilter,
    const TNameTableToSchemaIdMapping& idMapping,
    const TNameTablePtr& nameTable)
{
    if (columnFilter.IsUniversal()) {
        return columnFilter;
    }
    auto remappedFilterIndexes = columnFilter.GetIndexes();
    for (auto& index : remappedFilterIndexes) {
        if (index < 0 || index >= std::ssize(idMapping)) {
            THROW_ERROR_EXCEPTION(
                "Column filter contains invalid index: actual %v, expected in range [0, %v]",
                index,
                idMapping.size() - 1);
        }
        if (idMapping[index] == -1) {
            THROW_ERROR_EXCEPTION(
                NTabletClient::EErrorCode::ColumnNotFound,
                "Invalid column %Qv in column filter",
                nameTable->GetName(index));
        }
        index = idMapping[index];
    }
    return TColumnFilter(std::move(remappedFilterIndexes));
}

void ValidateVersionedLookupColumnFilter(
    const TColumnFilter& columnFilter,
    int keyColumnCount)
{
    if (columnFilter.IsUniversal()) {
        return;
    }

    bool valueColumnSeen = false;
    for (int index : columnFilter.GetIndexes()) {
        if (index >= keyColumnCount) {
            valueColumnSeen = true;
        } else if (valueColumnSeen) {
            THROW_ERROR_EXCEPTION("Key columns must precede value columns in versioned lookup column filter")
                .With("column_filter", columnFilter.GetIndexes())
                .With("key_column_id", index);
        }
    }
}

std::vector<std::string> GetLookupColumns(const TColumnFilter& columnFilter, const TTableSchema& schema)
{
    std::vector<std::string> columns;
    if (columnFilter.IsUniversal()) {
        columns.reserve(schema.Columns().size());
        for (const auto& columnSchema : schema.Columns()) {
            columns.push_back(columnSchema.Name());
        }
    } else {
        columns.reserve(columnFilter.GetIndexes().size());
        for (auto index : columnFilter.GetIndexes()) {
            columns.push_back(schema.Columns()[index].Name());
        }
    }
    return columns;
}

void RemapValueIds(
    TVersionedRow /*row*/,
    std::vector<TTypeErasedRow>& rows,
    const std::vector<int>& mapping)
{
    for (auto untypedRow : rows) {
        auto row = TMutableVersionedRow(untypedRow);
        if (!row) {
            continue;
        }
        for (auto& value : row.Keys()) {
            auto id = value.Id;
            YT_VERIFY(id < mapping.size() && mapping[id] != -1);
            value.Id = mapping[id];
        }
        for (auto& value : row.Values()) {
            auto id = value.Id;
            YT_VERIFY(id < mapping.size() && mapping[id] != -1);
            value.Id = mapping[id];
        }
    }
}

void RemapValueIds(
    TUnversionedRow /*row*/,
    std::vector<TTypeErasedRow>& rows,
    const std::vector<int>& mapping)
{
    for (auto untypedRow : rows) {
        auto row = TMutableUnversionedRow(untypedRow);
        if (!row) {
            continue;
        }
        for (int index = 0; index < static_cast<int>(row.GetCount()); ++index) {
            auto id = row[index].Id;
            YT_VERIFY(id < mapping.size() && mapping[id] != -1);
            row[index].Id = mapping[id];
        }
    }
}

std::vector<int> BuildResponseIdMapping(const TColumnFilter& remappedColumnFilter)
{
    std::vector<int> mapping;
    for (int index = 0; index < std::ssize(remappedColumnFilter.GetIndexes()); ++index) {
        int id = remappedColumnFilter.GetIndexes()[index];
        if (id >= std::ssize(mapping)) {
            mapping.resize(id + 1, -1);
        }
        mapping[id] = index;
    }
    return mapping;
}

TTimestamp ExtractTimestampFromPulledRow(TVersionedRow row)
{
    auto writeTimestampCount = row.GetWriteTimestampCount();
    auto deleteTimestampCount = row.GetDeleteTimestampCount();

    if (writeTimestampCount > 1 || deleteTimestampCount > 1) {
        THROW_ERROR_EXCEPTION("Unexpected timestamps in pulled rows")
            .With("write_timestamp_count", writeTimestampCount)
            .With("delete_timestamp_count", deleteTimestampCount)
            .With("key", ToOwningKey(row));
    }

    if (writeTimestampCount > 0 && deleteTimestampCount > 0) {
        auto writeTimestamp = row.WriteTimestamps()[0];
        auto deleteTimestamp = row.DeleteTimestamps()[0];
        if (writeTimestamp != deleteTimestamp) {
            THROW_ERROR_EXCEPTION("Timestamps mismatch in pulled row")
                .With("write_timestamp", writeTimestamp)
                .With("delete_timestamp", deleteTimestamp)
                .With("key", ToOwningKey(row));
        }

        return writeTimestamp;
    }

    if (writeTimestampCount > 0) {
        return row.WriteTimestamps()[0];
    }
    if (deleteTimestampCount > 0) {
        return row.DeleteTimestamps()[0];
    }

    THROW_ERROR_EXCEPTION("Pulled a row without timestamps")
        .With("key", ToOwningKey(row));
}

////////////////////////////////////////////////////////////////////////////////

i64 ReserveMemory(
    IReservingMemoryUsageTrackerPtr& reservingTracker,
    i64 initialAmount,
    int requestCount)
{
    i64 reservedBytes = initialAmount;
    bool memoryReserved = false;
    i64 minReservedBytes = MinPullDataSize * requestCount;

    while (reservedBytes >= minReservedBytes) {
        if (reservingTracker->TryReserve(reservedBytes).IsOK()) {
            memoryReserved = true;
            break;
        }

        reservedBytes /= 2;
    }

    if (!memoryReserved) {
        // Acquire the bare minimum amount of memory unconditionally.
        reservingTracker->Acquire(minReservedBytes);
        return minReservedBytes;
    }

    return reservedBytes;
}

std::vector<TTabletInfo> GetChaosTabletInfosImpl(
    TClient& client,
    const TTableMountInfoPtr& tableInfo,
    const std::vector<int>& tabletIndexes,
    const TGetTabletInfosOptions& options,
    const TLogger& Logger)
{
    if (!tableInfo->ReplicationCardId) {
        return {};
    }

    TGetReplicationCardOptions replicationCardGetOptions;
    replicationCardGetOptions.IncludeHistory = true;
    auto futureReplicationCard = client.GetReplicationCard(tableInfo->ReplicationCardId, replicationCardGetOptions);
    auto replicationCard = WaitForFast(futureReplicationCard).ValueOrThrow();

    const auto& clusterDirectory = client.GetNativeConnection()->GetClusterDirectory();
    auto clientOptions = NNative::TClientOptions::FromUser(NSecurityClient::ReplicatorUserName);

    std::vector<TFuture<std::vector<TTabletInfo>>> tabletInfoFutures;
    std::vector<TReplicaId> replicaIds;
    std::vector<IClientPtr> clients;

    for (const auto& [replicaId, replicaInfo] : replicationCard->Replicas) {
        if (replicaInfo.ContentType != ETableReplicaContentType::Queue ||
            !IsReplicaReallySync(replicaInfo.Mode, replicaInfo.State, replicaInfo.History))
        {
            continue;
        }

        auto alienConnection = clusterDirectory->FindConnection(replicaInfo.ClusterName);
        if (!alienConnection) {
            continue;
        }

        auto alienClient = alienConnection->CreateNativeClient(clientOptions);
        tabletInfoFutures.push_back(alienClient->GetTabletInfos(replicaInfo.ReplicaPath, tabletIndexes, options));
        replicaIds.push_back(replicaId);
        clients.push_back(std::move(alienClient));
    }

    if (tabletInfoFutures.empty()) {
        THROW_ERROR_EXCEPTION("No sync replicas found")
            .With("table_path", tableInfo->Path)
            .With("table_id", tableInfo->TableId)
            .With("table_replication_card_id", tableInfo->ReplicationCardId);
    }

    auto result = WaitFor(AllSet(std::move(tabletInfoFutures)).AsUnique())
        .ValueOrThrow();

    i64 tabletIndexesSize = std::ssize(tabletIndexes);
    for (i64 i = 0; i < std::ssize(result); ++i) {
        if (auto& replicaTabletInfos = result[i]; replicaTabletInfos.IsOK()) {
            if (i64 replicaTabletInfosSize = std::ssize(replicaTabletInfos.Value());
                replicaTabletInfosSize != tabletIndexesSize)
            {
                replicaTabletInfos = TError("Replica %v returned %v tablet infos for %v requested tablets",
                    replicaIds[i],
                    replicaTabletInfosSize,
                    tabletIndexesSize);
            }
        } else {
            replicaTabletInfos = replicaTabletInfos.With("replica_id", replicaIds[i]);
        }
    }

    std::vector<TError> accumulatedErrors;
    auto replicaTabletInfosIt = result.begin();
    for (; replicaTabletInfosIt != result.end() && !replicaTabletInfosIt->IsOK(); ++replicaTabletInfosIt) {
        YT_TLOG_DEBUG("Could not get tablet infos from replica")
            .With("TablePath", tableInfo->Path)
            .With("TableId", tableInfo->TableId)
            .With("ReplicationCardId", tableInfo->ReplicationCardId)
            .With(*replicaTabletInfosIt);

        accumulatedErrors.push_back(std::move(*replicaTabletInfosIt));
    }

    if (replicaTabletInfosIt == result.end()) {
        THROW_ERROR_EXCEPTION("No valid answers from replicas")
            .With(std::move(accumulatedErrors))
            .With("table_path", tableInfo->Path)
            .With("table_id", tableInfo->TableId)
            .With("table_replication_card_id", tableInfo->ReplicationCardId);
    }

    auto tabletInfos = std::move(replicaTabletInfosIt->Value());
    ++replicaTabletInfosIt;

    for (; replicaTabletInfosIt != result.end(); ++replicaTabletInfosIt) {
        if (!replicaTabletInfosIt->IsOK()) {
            YT_TLOG_DEBUG("Could not get tablet infos from replica")
                .With("TablePath", tableInfo->Path)
                .With("TableId", tableInfo->TableId)
                .With("ReplicationCardId", tableInfo->ReplicationCardId)
                .With(*replicaTabletInfosIt);
            continue;
        }

        const auto& replicaTabletInfos = replicaTabletInfosIt->Value();

        for (int tabletIndexIndex = 0; tabletIndexIndex < tabletIndexesSize; ++tabletIndexIndex) {
            auto& resultTabletInfo = tabletInfos[tabletIndexIndex];
            const auto& patchTabletInfo = replicaTabletInfos[tabletIndexIndex];

            resultTabletInfo.BarrierTimestamp = std::min(
                resultTabletInfo.BarrierTimestamp,
                patchTabletInfo.BarrierTimestamp);
            resultTabletInfo.LastWriteTimestamp = std::max(
                resultTabletInfo.LastWriteTimestamp,
                patchTabletInfo.LastWriteTimestamp);
            resultTabletInfo.TrimmedRowCount = std::max(
                resultTabletInfo.TrimmedRowCount,
                patchTabletInfo.TrimmedRowCount);
            resultTabletInfo.TotalRowCount = std::min(
                resultTabletInfo.TotalRowCount,
                patchTabletInfo.TotalRowCount);
            if (resultTabletInfo.FlushedRowCount && patchTabletInfo.FlushedRowCount) {
                resultTabletInfo.FlushedRowCount = std::min(
                    *resultTabletInfo.FlushedRowCount,
                    *patchTabletInfo.FlushedRowCount);
            } else {
                resultTabletInfo.FlushedRowCount.reset();
            }
        }
    }

    return tabletInfos;
}

////////////////////////////////////////////////////////////////////////////////

class TQueryPreparer
    : public virtual TRefCounted
    , public IPrepareCallbacks
{
public:
    TQueryPreparer(
        ITableMountCachePtr tableMountCache,
        IInvokerPtr invoker,
        TYPath udfRegistryPath,
        IFunctionRegistry* functionRegistry,
        TVersionedReadOptions versionedReadOptions = {},
        TDetailedProfilingInfoPtr detailedProfilingInfo = nullptr,
        TSelectRowsOptions::TExpectedTableSchemas expectedTableSchemas = {})
        : TableMountCache_(std::move(tableMountCache))
        , Invoker_(std::move(invoker))
        , UdfRegistryPath_(std::move(udfRegistryPath))
        , FunctionRegistry_(functionRegistry)
        , VersionedReadOptions_(std::move(versionedReadOptions))
        , DetailedProfilingInfo_(std::move(detailedProfilingInfo))
        , ExpectedTableSchemas_(std::move(expectedTableSchemas))
    { }

    TFuture<TDataSplit> GetInitialSplit(const TYPath& path) override
    {
        return BIND(&TQueryPreparer::DoGetInitialSplit, MakeStrong(this))
            .AsyncVia(Invoker_)
            .Run(path);
    }

    void FetchFunctions(TRange<std::string> names, const TTypeInferrerMapPtr& typeInferrers, EExecutionBackend executionBackend) override
    {
        MergeFrom(typeInferrers.Get(), *GetBuiltinTypeInferrers());

        std::vector<std::string> externalNames;
        for (const auto& name : names) {
            auto found = typeInferrers->find(name);
            if (found == typeInferrers->end()) {
                externalNames.push_back(name);
            }
        }

        auto descriptors = WaitFor(FunctionRegistry_->FetchFunctions(UdfRegistryPath_, externalNames, executionBackend))
            .ValueOrThrow();

        AppendUdfDescriptors(typeInferrers, ExternalCGInfo_, externalNames, descriptors, executionBackend);
    }

    TExternalCGInfoPtr GetExternalCGInfo() const
    {
        return ExternalCGInfo_;
    }

private:
    const ITableMountCachePtr TableMountCache_;
    const IInvokerPtr Invoker_;
    const TYPath UdfRegistryPath_;
    IFunctionRegistry* const FunctionRegistry_;
    const TVersionedReadOptions VersionedReadOptions_;
    const TDetailedProfilingInfoPtr DetailedProfilingInfo_;
    const TSelectRowsOptions::TExpectedTableSchemas ExpectedTableSchemas_;

    const TExternalCGInfoPtr ExternalCGInfo_ = New<TExternalCGInfo>();

    static TTableSchemaPtr GetTableSchema(
        const TRichYPath& path,
        const TTableMountInfoPtr& tableInfo)
    {
        if (auto pathSchema = path.GetSchema()) {
            if (tableInfo->Dynamic) {
                THROW_ERROR_EXCEPTION("Explicit YPath \"schema\" specification is only allowed for static tables");
            }
            return pathSchema;
        }

        return tableInfo->Schemas[ETableSchemaKind::Query];
    }

    TDataSplit DoGetInitialSplit(const TRichYPath& path)
    {
        NProfiling::TWallTimer timer;
        auto tableInfo = WaitFor(TableMountCache_->GetTableInfo(path.GetPath()))
            .ValueOrThrow();
        auto mountCacheWaitTime = timer.GetElapsedTime();

        if (DetailedProfilingInfo_ && tableInfo->EnableDetailedProfiling) {
            DetailedProfilingInfo_->MountCacheWaitTime += mountCacheWaitTime;
        }

        tableInfo->ValidateNotPhysicallyLog();

        if (auto it = ExpectedTableSchemas_.find(path.GetPath())) {
            try {
                ValidateTableSchemaUpdateInternal(
                    *it->second,
                    *tableInfo->Schemas[ETableSchemaKind::Primary],
                    SchemaUpdateEnabledFeatures,
                    /*isTableDynamic*/ true,
                    /*isTableEmpty*/ false,
                    /*allowAlterKeyColumnToAny*/ false,
                    /*allowResetMaxInlineHunkSize*/ true);
            } catch (const std::exception& ex) {
                auto error = TError(NTabletClient::EErrorCode::TableSchemaIncompatible, "Schema validation failed during replica fallback")
                    .With(std::string(UpstreamReplicaIdAttributeName), tableInfo->UpstreamReplicaId)
                    .With(ex);

                THROW_ERROR error;
            }
        }

        auto tableSchema = GetTableSchema(path, tableInfo);
        return TDataSplit{
            .ObjectId = tableInfo->TableId,
            .TableSchema = VersionedReadOptions_.ReadMode == EVersionedIOMode::LatestTimestamp
                ? ToLatestTimestampSchema(tableSchema)
                : std::move(tableSchema),
            .MountRevision = tableInfo->PrimaryRevision,
        };
    }
};

////////////////////////////////////////////////////////////////////////////////

std::pair<i128, i128> GetUniformReshardColumnBounds(const TColumnSchema& column)
{
    auto type = column.CastToV1Type();
    bool isSigned = IsIntegralTypeSigned(type);
    i128 size = static_cast<i128>(1) << GetIntegralTypeBitWidth(type);
    i128 lower = isSigned ? -size / 2 : 0;
    i128 upper = lower + size - 1;

    if (column.Expression()) {
        auto parsed = ParseSource(*column.Expression(), EParseMode::Expression);
        auto* binaryExpression = std::get<NAst::TExpressionPtr>(parsed->AstHead.Ast)->As<NAst::TBinaryOpExpression>();
        if (binaryExpression && binaryExpression->Opcode == EBinaryOp::Modulo &&
            binaryExpression->Rhs.size() == 1)
        {
            auto* literal = binaryExpression->Rhs.front()->As<NAst::TLiteralExpression>();
            if (literal && IsIntegralType(GetType(literal->Value))) {
                auto value = GetValue(literal->Value);
                i128 modulo = value.Type == EValueType::Int64
                    ? static_cast<i128>(value.Data.Int64)
                    : static_cast<i128>(value.Data.Uint64);
                if (modulo == 0) {
                    THROW_ERROR_EXCEPTION("Cannot pick uniform pivot keys for a modulo expression with zero divisor")
                        .With("column", column.Name());
                }
                if (modulo > 0) {
                    lower = std::max(lower, isSigned ? -modulo + 1 : static_cast<i128>(0));
                    upper = std::min(upper, modulo - 1);
                }
            }
        }
    }

    return {lower, upper};
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

std::vector<TTabletInfo> TClient::DoGetTabletInfos(
    const TYPath& path,
    const std::vector<int>& tabletIndexes,
    const TGetTabletInfosOptions& options)
{
    const auto& tableMountCache = Connection_->GetTableMountCache();
    auto tableInfo = WaitFor(tableMountCache->GetTableInfo(path))
        .ValueOrThrow();

    if (tableInfo->IsChaosReplicated()) {
        return GetChaosTabletInfosImpl(*this, tableInfo, tabletIndexes, options, Logger);
    }

    return GetTabletInfosImpl(tableInfo, tabletIndexes, options);
}

std::vector<TTabletInfo> TClient::GetTabletInfosByTabletIds(
    const TYPath& path,
    const std::vector<TTabletId>& tabletIds,
    const TGetTabletInfosOptions& options)
{
    const auto& tableMountCache = Connection_->GetTableMountCache();
    auto tableInfo = WaitFor(tableMountCache->GetTableInfo(path))
        .ValueOrThrow();

    THashMap<TTabletId, int> tabletIdToTabletIndex;
    for (int tabletIndex = 0; tabletIndex < std::ssize(tableInfo->Tablets); ++tabletIndex) {
        tabletIdToTabletIndex[tableInfo->Tablets[tabletIndex]->TabletId] = tabletIndex;
    }

    std::vector<int> tabletIndexes;
    for (const auto& tabletId : tabletIds) {
        auto tabletIndex = tabletIdToTabletIndex.find(tabletId);

        // TODO(alexelex): retry due to reshard
        if (tabletIndex == tabletIdToTabletIndex.end()) {
            THROW_ERROR_EXCEPTION(
                NTabletClient::EErrorCode::NoSuchTablet,
                "No such tablet %v",
                tabletId);
        }
        tabletIndexes.push_back(tabletIndex->second);
    }
    return GetTabletInfosImpl(tableInfo, tabletIndexes, options);
}

std::vector<TTabletInfo> TClient::GetTabletInfosImpl(
    const TTableMountInfoPtr& tableInfo,
    const std::vector<int>& tabletIndexes,
    const TGetTabletInfosOptions& options)
{
    return CallAndRetryIfMetadataCacheIsInconsistent(
        GetNativeConnection(),
        /*profilingInfo*/ nullptr,
        Logger,
        [&] {
            return DoGetTabletInfosImpl(tableInfo, tabletIndexes, options);
        });
}

std::vector<TTabletInfo> TClient::DoGetTabletInfosImpl(
    const TTableMountInfoPtr& tableInfo,
    const std::vector<int>& tabletIndexes,
    const TGetTabletInfosOptions& options)
{
    tableInfo->ValidateDynamic();

    struct TTabletBatch
    {
        std::vector<TTabletId> TabletIds;
        std::vector<int> ResultIndexes;
    };

    THashMap<TCellId, TTabletBatch> cellIdToTabletBatch;
    std::vector<TCellId> cellIds;

    for (int resultIndex = 0; resultIndex < std::ssize(tabletIndexes); ++resultIndex) {
        auto tabletIndex = tabletIndexes[resultIndex];
        auto tabletInfo = tableInfo->GetTabletByIndexOrThrow(tabletIndex);
        ValidateTabletNotUnmounted(tableInfo, tabletInfo);

        auto [it, emplaced] = cellIdToTabletBatch.try_emplace(tabletInfo->CellId);
        if (emplaced) {
            cellIds.push_back(it->first);
        }
        it->second.TabletIds.push_back(tabletInfo->TabletId);
        it->second.ResultIndexes.push_back(resultIndex);
    }

    auto cellDescriptorsByPeer = GroupCellDescriptorsByPeer(Connection_, cellIds);

    std::vector<TFuture<TQueryServiceProxy::TRspGetTabletInfoPtr>> futures;
    futures.reserve(cellDescriptorsByPeer.size());
    for (const auto& cellDescriptors : cellDescriptorsByPeer) {
        auto channel = GetReadCellChannelOrThrow(*cellDescriptors[0]);

        TQueryServiceProxy proxy(channel);
        proxy.SetDefaultTimeout(options.Timeout.value_or(Connection_->GetConfig()->DefaultGetTabletInfosTimeout));

        auto req = proxy.GetTabletInfo();
        req->SetResponseHeavy(true);
        for (const auto& cellDescriptor : cellDescriptors) {
            auto cellId = cellDescriptor->CellId;
            const auto& tabletBatch = GetOrCrash(cellIdToTabletBatch, cellId);
            for (auto tabletId : tabletBatch.TabletIds) {
                ToProto(req->add_tablet_ids(), tabletId);
                ToProto(req->add_cell_ids(), cellId);
            }
        }

        req->set_request_errors(options.RequestErrors);
        futures.push_back(req->Invoke());
    }

    auto responses = WaitFor(AllSucceeded(std::move(futures)))
        .ValueOrThrow();

    std::vector<TTabletInfo> results(tabletIndexes.size());
    for (int responseIndex = 0; responseIndex < std::ssize(responses); ++responseIndex) {
        const auto& response = responses[responseIndex];
        const auto& cellDescriptors = cellDescriptorsByPeer[responseIndex];

        int indexInResponse = 0;
        for (const auto& cellDescriptor : cellDescriptors) {
            auto cellId = cellDescriptor->CellId;
            const auto& tabletBatch = GetOrCrash(cellIdToTabletBatch, cellId);
            for (int resultIndex : tabletBatch.ResultIndexes) {
                auto& result = results[resultIndex];

                const auto& tabletInfo = response->tablets(indexInResponse++);

                result.TotalRowCount = tabletInfo.total_row_count();
                result.TrimmedRowCount = tabletInfo.trimmed_row_count();
                result.FlushedRowCount = YT_OPTIONAL_FROM_PROTO(tabletInfo, flushed_row_count);
                result.DelayedLocklessRowCount = tabletInfo.delayed_lockless_row_count();
                result.BarrierTimestamp = FromProto<NTransactionClient::TTimestamp>(tabletInfo.barrier_timestamp());
                result.LastWriteTimestamp = FromProto<NTransactionClient::TTimestamp>(tabletInfo.last_write_timestamp());
                result.TableReplicaInfos = tabletInfo.replicas().empty()
                    ? std::nullopt
                    : std::make_optional(std::vector<TTabletInfo::TTableReplicaInfo>());
                if (options.RequestErrors) {
                    FromProto(&result.TabletErrors, tabletInfo.tablet_errors());
                }

                for (const auto& protoReplicaInfo : tabletInfo.replicas()) {
                    auto& currentReplica = result.TableReplicaInfos->emplace_back();
                    currentReplica.ReplicaId = FromProto<TGuid>(protoReplicaInfo.replica_id());
                    currentReplica.LastReplicationTimestamp = FromProto<NTransactionClient::TTimestamp>(protoReplicaInfo.last_replication_timestamp());
                    currentReplica.Mode = FromProto<ETableReplicaMode>(protoReplicaInfo.mode());
                    currentReplica.CurrentReplicationRowIndex = protoReplicaInfo.current_replication_row_index();
                    currentReplica.CommittedReplicationRowIndex = protoReplicaInfo.committed_replication_row_index();
                    if (options.RequestErrors && protoReplicaInfo.has_replication_error()) {
                        FromProto(&currentReplica.ReplicationError, protoReplicaInfo.replication_error());
                    }
                }
            }
        }

        YT_VERIFY(indexInResponse == response->tablets_size());
    }

    return results;
}

TGetTabletErrorsResult TClient::DoGetTabletErrors(
    const TYPath& path,
    const TGetTabletErrorsOptions& options)
{
    auto masterReadOptions = TMasterReadOptions{
        .ReadFrom = EMasterChannelKind::Cache
    };

    auto proxy = CreateObjectServiceReadProxy(masterReadOptions);
    auto req = TTableYPathProxy::Get(path + "/@tablets");
    SetCachingHeader(req, masterReadOptions);

    auto rsp = WaitFor(proxy.Execute(req))
        .ValueOrThrow();
    auto tabletsNode = ConvertToNode(TYsonString(rsp->value()))->AsList();

    i64 limit = options.Limit.value_or(Connection_->GetConfig()->DefaultGetTabletErrorsLimit);
    i64 tabletIndex = 0;
    auto tablets = tabletsNode->GetChildren();

    auto getTabletIdsToRequest = [&] {
        i64 errorCount = 0;
        i64 replicationErrorCount = 0;
        bool incomplete = false;

        std::vector<TTabletId> tabletIdsToRequest;
        for (; tabletIndex < std::ssize(tablets); ++tabletIndex) {
            auto tabletNode = tablets[tabletIndex]->AsMap();
            if (ConvertTo<ETabletState>(tabletNode->GetChildOrThrow("state")) == ETabletState::Unmounted) {
                continue;
            }

            auto tabletId = ConvertTo<TTabletId>(tabletNode->GetChildOrThrow("tablet_id"));

            if (errorCount <= limit &&
                tabletNode->GetChildOrThrow("error_count")->AsInt64()->GetValue() > 0)
            {
                if (errorCount < limit) {
                    tabletIdsToRequest.push_back(tabletId);
                } else {
                    incomplete = true;
                }
                ++errorCount;
            }

            if (replicationErrorCount <= limit &&
                tabletNode->GetChildOrThrow("replication_error_count")->AsInt64()->GetValue() > 0)
            {
                if (replicationErrorCount < limit) {
                    if (tabletIdsToRequest.empty() || tabletIdsToRequest.back() != tabletId) {
                        tabletIdsToRequest.push_back(tabletId);
                    }
                } else {
                    incomplete = true;
                }
                ++replicationErrorCount;
            }

            if (replicationErrorCount >= limit && errorCount >= limit && incomplete) {
                break;
            }
        }

        ++tabletIndex;

        return std::tuple(tabletIdsToRequest, incomplete);
    };

    auto hasAnyReportedTabletErrors = [&] (const std::vector<TTabletInfo>& tabletInfos) {
        for (const auto& tabletInfo : tabletInfos) {
            if (!tabletInfo.TabletErrors.empty()) {
                return true;
            }

            if (!tabletInfo.TableReplicaInfos) {
                continue;
            }

            for (const auto& replicaInfo : *tabletInfo.TableReplicaInfos) {
                if (!replicaInfo.ReplicationError.IsOK()) {
                    return true;
                }
            }
        }

        return false;
    };

    constexpr int RetryCount = 5;
    int retryIndex = 0;

    bool incomplete = false;
    std::vector<TTabletInfo> tabletInfos;
    std::vector<TTabletId> tabletIdsToRequest;
    TGetTabletInfosOptions getTabletInfosOptions{{.Timeout = options.Timeout}, /*RequestErrors*/ true};
    do {
        std::tie(tabletIdsToRequest, incomplete) = getTabletIdsToRequest();

        tabletInfos = GetTabletInfosByTabletIds(
            path,
            tabletIdsToRequest,
            getTabletInfosOptions);

        ++retryIndex;
    } while (incomplete && !hasAnyReportedTabletErrors(tabletInfos) && retryIndex < RetryCount);

    TGetTabletErrorsResult result{.Incomplete = incomplete};
    for (int resultIndex = 0; resultIndex < std::ssize(tabletInfos); ++resultIndex) {
        if (!tabletInfos[resultIndex].TabletErrors.empty()) {
            result.TabletErrors[tabletIdsToRequest[resultIndex]] = std::move(tabletInfos[resultIndex].TabletErrors);
        }
        if (tabletInfos[resultIndex].TableReplicaInfos) {
            for (auto& replicaInfo : tabletInfos[resultIndex].TableReplicaInfos.value()) {
                if (!replicaInfo.ReplicationError.IsOK()) {
                    result.ReplicationErrors[replicaInfo.ReplicaId].push_back(std::move(replicaInfo.ReplicationError));
                }
            }
        }
    }

    return result;
}

TClient::TEncoderWithMapping TClient::GetLookupRowsEncoder() const
{
    return [] (
        const TColumnFilter& remappedColumnFilter,
        const std::vector<TUnversionedRow>& remappedKeys) -> std::vector<TSharedRef>
    {
        NTableClient::NProto::TReqLookupRows req;
        if (remappedColumnFilter.IsUniversal()) {
            req.clear_column_filter();
        } else {
            ToProto(req.mutable_column_filter()->mutable_indexes(), remappedColumnFilter.GetIndexes());
        }

        auto writer = CreateWireProtocolWriter();
        writer->WriteCommand(EWireProtocolCommand::LookupRows);
        writer->WriteMessage(req);
        writer->WriteSchemafulRowset(remappedKeys);
        return writer->Finish();
    };
}

TClient::TDecoderWithMapping TClient::GetLookupRowsDecoder() const
{
    return [] (
        const TSchemaData& schemaData,
        IWireProtocolReader* reader) -> TTypeErasedRow
    {
        return reader->ReadSchemafulRow(schemaData, true).ToTypeErasedRow();
    };
}

TUnversionedLookupRowsResult TClient::DoLookupRows(
    const TYPath& path,
    TNameTablePtr nameTable,
    const TSharedRange<NTableClient::TLegacyKey>& keys,
    const TLookupRowsOptions& options)
{
    TReplicaFallbackHandler<TUnversionedLookupRowsResult> fallbackHandler = [&] (
        const TReplicaFallbackInfo& replicaFallbackInfo)
    {
        auto unresolveOptions = options;
        unresolveOptions.ReplicaConsistency = EReplicaConsistency::None;
        unresolveOptions.FallbackTableSchema = replicaFallbackInfo.OriginalTableSchema;
        unresolveOptions.FallbackReplicaId = replicaFallbackInfo.ReplicaId;

        return replicaFallbackInfo.Client->LookupRows(
            replicaFallbackInfo.Path,
            nameTable,
            keys,
            unresolveOptions);
    };

    return CallAndRetryIfMetadataCacheIsInconsistent(
        GetNativeConnection(),
        options.DetailedProfilingInfo,
        Logger,
        [&] {
            return DoLookupRowsOnce<IUnversionedRowset, TUnversionedRow>(
                path,
                nameTable,
                keys,
                options,
                /*retentionConfig*/ TYsonString(),
                GetLookupRowsEncoder(),
                GetLookupRowsDecoder(),
                fallbackHandler);
        });
}

TVersionedLookupRowsResult TClient::DoVersionedLookupRows(
    const TYPath& path,
    TNameTablePtr nameTable,
    const TSharedRange<NTableClient::TLegacyKey>& keys,
    const TVersionedLookupRowsOptions& options)
{
    TEncoderWithMapping encoder = [] (
        const TColumnFilter& remappedColumnFilter,
        const std::vector<TUnversionedRow>& remappedKeys) -> std::vector<TSharedRef>
    {
        NTableClient::NProto::TReqVersionedLookupRows req;
        if (remappedColumnFilter.IsUniversal()) {
            req.clear_column_filter();
        } else {
            ToProto(req.mutable_column_filter()->mutable_indexes(), remappedColumnFilter.GetIndexes());
        }

        auto writer = CreateWireProtocolWriter();
        writer->WriteCommand(EWireProtocolCommand::VersionedLookupRows);
        writer->WriteMessage(req);
        writer->WriteSchemafulRowset(remappedKeys);
        return writer->Finish();
    };

    TDecoderWithMapping decoder = [] (
        const TSchemaData& schemaData,
        IWireProtocolReader* reader) -> TTypeErasedRow
    {
        return reader->ReadVersionedRow(schemaData, true).ToTypeErasedRow();
    };

    TReplicaFallbackHandler<TVersionedLookupRowsResult> fallbackHandler = [&] (
        const TReplicaFallbackInfo& replicaFallbackInfo)
    {
        auto unresolveOptions = options;
        unresolveOptions.ReplicaConsistency = EReplicaConsistency::None;
        unresolveOptions.FallbackTableSchema = replicaFallbackInfo.OriginalTableSchema;
        unresolveOptions.FallbackReplicaId = replicaFallbackInfo.ReplicaId;

        return replicaFallbackInfo.Client->VersionedLookupRows(
            replicaFallbackInfo.Path,
            nameTable,
            keys,
            unresolveOptions);
    };

    if (options.VersionedReadOptions.ReadMode != NTableClient::EVersionedIOMode::Default) {
        THROW_ERROR_EXCEPTION("Versioned lookup does not support versioned read mode %Qlv",
            options.VersionedReadOptions.ReadMode);
    }

    TYsonString retentionConfig;
    if (options.RetentionConfig) {
        retentionConfig = ConvertToYsonString(options.RetentionConfig);
    }

    if (options.RetentionTimestamp) {
        THROW_ERROR_EXCEPTION("Versioned lookup does not support retention timestamp");
    }

    return CallAndRetryIfMetadataCacheIsInconsistent(
        GetNativeConnection(),
        options.DetailedProfilingInfo,
        Logger,
        [&] {
            return DoLookupRowsOnce<IVersionedRowset, TVersionedRow>(
                path,
                nameTable,
                keys,
                options,
                retentionConfig,
                encoder,
                decoder,
                fallbackHandler);
        });
}

std::vector<TUnversionedLookupRowsResult> TClient::DoMultiLookupRows(
    const std::vector<TMultiLookupSubrequest>& subrequests,
    const TMultiLookupOptions& options)
{
    std::vector<TFuture<TUnversionedLookupRowsResult>> asyncResults;
    asyncResults.reserve(subrequests.size());
    for (const auto& subrequest : subrequests) {
        TLookupRowsOptions lookupRowsOptions;
        static_cast<TTabletReadOptionsBase&>(lookupRowsOptions) = options;
        static_cast<TMultiplexingBandOptions&>(lookupRowsOptions) = options;
        static_cast<TLookupRequestOptions&>(lookupRowsOptions) = std::move(subrequest.Options);

        asyncResults.push_back(BIND(
            [
                =,
                this,
                this_ = MakeStrong(this),
                lookupRowsOptions = std::move(lookupRowsOptions)
            ] {
                TReplicaFallbackHandler<TUnversionedLookupRowsResult> fallbackHandler = [&] (
                    const TReplicaFallbackInfo& replicaFallbackInfo)
                {
                    auto unresolveOptions = lookupRowsOptions;
                    unresolveOptions.ReplicaConsistency = EReplicaConsistency::None;
                    unresolveOptions.FallbackTableSchema = replicaFallbackInfo.OriginalTableSchema;
                    unresolveOptions.FallbackReplicaId = replicaFallbackInfo.ReplicaId;

                    return replicaFallbackInfo.Client->LookupRows(
                        replicaFallbackInfo.Path,
                        subrequest.NameTable,
                        subrequest.Keys,
                        unresolveOptions);
                };

                return CallAndRetryIfMetadataCacheIsInconsistent(
                    GetNativeConnection(),
                    lookupRowsOptions.DetailedProfilingInfo,
                    Logger,
                    [&] {
                        return DoLookupRowsOnce<IUnversionedRowset, TUnversionedRow>(
                            subrequest.Path,
                            subrequest.NameTable,
                            subrequest.Keys,
                            lookupRowsOptions,
                            /*retentionConfig*/ TYsonString(),
                            GetLookupRowsEncoder(),
                            GetLookupRowsDecoder(),
                            fallbackHandler);
                    });
            })
            .AsyncVia(GetCurrentInvoker())
            .Run());
    }

    return WaitFor(AllSucceeded(std::move(asyncResults)))
        .ValueOrThrow();
}

template <class IRowset, class TRow>
TLookupRowsResult<IRowset> TClient::DoLookupRowsOnce(
    const TYPath& path,
    const TNameTablePtr& nameTable,
    const TSharedRange<TLegacyKey>& keys,
    const TLookupRowsOptionsBase& options,
    const TYsonString& retentionConfig,
    TEncoderWithMapping encoderWithMapping,
    TDecoderWithMapping decoderWithMapping,
    TReplicaFallbackHandler<TLookupRowsResult<IRowset>> replicaFallbackHandler)
{
    if (options.RetentionTimestamp > options.Timestamp) {
        THROW_ERROR_EXCEPTION("Retention timestamp cannot be greater than read timestamp")
            .With("retention_timestamp", options.RetentionTimestamp)
            .With("timestamp", options.Timestamp);
    }

    const auto connectionConfig = Connection_->GetConfig();

    const auto& tableMountCache = Connection_->GetTableMountCache();
    NProfiling::TWallTimer timer;
    auto tableInfo = WaitFor(tableMountCache->GetTableInfo(path))
        .ValueOrThrow();
    auto mountCacheWaitTime = timer.GetElapsedTime();

    if (const auto& accessLogger = Connection_->TryGetAccessLoggerIfEnabled()) {
        accessLogger->LogAccess({
            .User = Options_.GetAuthenticatedUser(),
            .TableId = tableInfo->TableId,
            .TablePath = tableInfo->Path,
            .Method = std::is_same_v<TRow, TVersionedRow> ? "VersionedLookupRows" : "LookupRows",
        });
    }

    tableInfo->ValidateDynamic();
    tableInfo->ValidateSorted();

    bool isTimestampedLookup = options.VersionedReadOptions.ReadMode == NTableClient::EVersionedIOMode::LatestTimestamp;

    auto schema = isTimestampedLookup
        ? ToLatestTimestampSchema(tableInfo->Schemas[ETableSchemaKind::Primary])
        : tableInfo->Schemas[ETableSchemaKind::Primary];

    if (options.FallbackReplicaId && tableInfo->UpstreamReplicaId != options.FallbackReplicaId) {
        THROW_ERROR_EXCEPTION("Invalid upstream replica id for chosen sync replica %Qv: expected %v, got %v",
            path,
            options.FallbackReplicaId,
            tableInfo->UpstreamReplicaId);
    }

    if (options.FallbackTableSchema && tableInfo->ReplicationCardId) {
        ValidateTableSchemaUpdateInternal(
            *options.FallbackTableSchema,
            *schema,
            SchemaUpdateEnabledFeatures,
            /*isTableDynamic*/ true,
            /*isTableEmpty*/ false,
            /*allowAlterKeyColumnToAny*/ false,
            /*allowResetMaxInlineHunkSize*/ true,
            {.AllowTimestampColumns = isTimestampedLookup});
    }

    auto idMapping = BuildColumnIdMapping(*schema, nameTable, options.AllowMissingKeyColumns);

    auto remappedColumnFilter = RemapColumnFilter(options.ColumnFilter, idMapping, nameTable);
    if constexpr (std::same_as<TRow, TVersionedRow>) {
        ValidateVersionedLookupColumnFilter(
            remappedColumnFilter,
            schema->GetKeyColumnCount());
    }

    auto resultSchema = schema->Filter(remappedColumnFilter, true);
    auto resultSchemaData = IWireProtocolReader::GetSchemaData(*schema, remappedColumnFilter);

    timer.Restart();
    NSecurityClient::TPermissionKey permissionKey{
        .Path = FromObjectId(tableInfo->TableId),
        .User = Options_.GetAuthenticatedUser(),
        .Permission = EPermission::Read,
        .Columns = GetLookupColumns(remappedColumnFilter, *schema),
    };
    const auto& permissionCache = Connection_->GetPermissionCache();
    WaitFor(permissionCache->Get(permissionKey))
        .ThrowOnError();
    auto permissionCacheWaitTime = timer.GetElapsedTime();

    if (options.DetailedProfilingInfo && tableInfo->EnableDetailedProfiling) {
        options.DetailedProfilingInfo->EnableDetailedTableProfiling = true;
        options.DetailedProfilingInfo->TablePath = path;
        options.DetailedProfilingInfo->MountCacheWaitTime = mountCacheWaitTime;
        options.DetailedProfilingInfo->PermissionCacheWaitTime = permissionCacheWaitTime;
    }

    if (keys.Empty()) {
        return {
            .Rowset = CreateRowset(resultSchema, TSharedRange<TRow>()),
        };
    }

    // NB: The server-side requires the keys to be sorted.
    using TSortedKey = std::pair<NTableClient::TLegacyKey, int>;
    std::vector<TSortedKey> sortedKeys;
    sortedKeys.reserve(keys.Size());
    auto sortedKeysGuard = TMemoryUsageTrackerGuard::TryAcquire(
        HeavyRequestMemoryUsageTracker_,
        keys.Size() * sizeof(TSortedKey))
        .ValueOrThrow();

    struct TLookupRowsInputBufferTag
    { };
    auto inputRowBuffer = New<TRowBuffer>(
        TLookupRowsInputBufferTag(),
        TChunkedMemoryPool::DefaultStartChunkSize,
        HeavyRequestMemoryUsageTracker_);

    auto evaluator = tableInfo->NeedKeyEvaluation
        ? Connection_->GetColumnEvaluatorCache()->Find(schema)
        : nullptr;

    for (int index = 0; index < std::ssize(keys); ++index) {
        ValidateClientKey(keys[index], *schema, idMapping, nameTable, options.AllowMissingKeyColumns);
        auto capturedKey = inputRowBuffer->CaptureAndPermuteRow(
            keys[index],
            *schema,
            schema->GetKeyColumnCount(),
            idMapping,
            /*validateDuplicateAndRequiredValueColumns*/ false);

        if (evaluator) {
            evaluator->EvaluateKeys(capturedKey, inputRowBuffer, /*preserveColumnsIds*/ false);
        }

        sortedKeys.emplace_back(capturedKey, index);
    }

    if (tableInfo->IsReplicated() ||
        tableInfo->IsChaosReplicated() ||
        (tableInfo->ReplicationCardId && options.ReplicaConsistency == EReplicaConsistency::Sync))
    {
        auto bannedReplicaTracker = static_cast<bool>(tableInfo->ReplicationCardId) || tableInfo->IsChaosReplicated()
            ? Connection_->GetBannedReplicaTrackerCache()->GetTracker(tableInfo->TableId)
            : nullptr;

        auto pickInSyncReplicas = [&] {
            if (tableInfo->ReplicationCardId) {
                auto replicationCard = GetSyncReplicationCard(Connection_, tableInfo->ReplicationCardId);
                bannedReplicaTracker->SyncReplicas(replicationCard);

                auto replicaIds = GetChaosTableInSyncReplicas(
                    tableInfo,
                    replicationCard,
                    nameTable,
                    evaluator,
                    MakeSharedRange(keys),
                    /*allKeys*/ false,
                    connectionConfig->EnableReadFromInSyncAsyncReplicas
                        ? options.Timestamp
                        : SyncLastCommittedTimestamp,
                    Logger);

                YT_TLOG_DEBUG("Picked in-sync replicas for lookup")
                    .With("TablePath", tableInfo->Path)
                    .With("ReplicaIds", replicaIds)
                    .With("Timestamp", options.Timestamp)
                    .With("ReplicationCardEra", replicationCard->Era)
                    .With("ReplicationCardCurrentTimestamp", replicationCard->CurrentTimestamp)
                    .With("EnableReadFromInSyncAsyncReplicas", connectionConfig->EnableReadFromInSyncAsyncReplicas);

                TTableReplicaInfoPtrList inSyncReplicas;
                for (auto replicaId : replicaIds) {
                    const auto& replica = GetOrCrash(replicationCard->Replicas, replicaId);
                    auto replicaInfo = New<TTableReplicaInfo>();
                    replicaInfo->ReplicaId = replicaId;
                    replicaInfo->ClusterName = replica.ClusterName;
                    replicaInfo->ReplicaPath = replica.ReplicaPath;
                    replicaInfo->Mode = replica.Mode;
                    inSyncReplicas.push_back(std::move(replicaInfo));
                }
                return inSyncReplicas;
            } else {
                auto inSyncReplicasFuture = PickInSyncReplicas(
                    Connection_,
                    tableInfo,
                    options,
                    sortedKeys);

                return WaitForFast(inSyncReplicasFuture)
                    .ValueOrThrow();
            }
        };

        auto pickedSyncReplicas = pickInSyncReplicas();
        TErrorOr<TLookupRowsResult<IRowset>> resultOrError;

        auto retryCountLimit = tableInfo->ReplicationCardId
            ? connectionConfig->ReplicaFallbackRetryCount
            : 0;

        THashMap<TReplicaId, TError> triedReplicaIds;
        for (int retryCount = 0; retryCount <= retryCountLimit; ++retryCount) {
            TTableReplicaInfoPtrList inSyncReplicas;
            std::vector<TTableReplicaId> bannedSyncReplicaIds;
            for (const auto& replicaInfo : pickedSyncReplicas) {
                if (bannedReplicaTracker && bannedReplicaTracker->IsReplicaBanned(replicaInfo->ReplicaId)) {
                    bannedSyncReplicaIds.push_back(replicaInfo->ReplicaId);
                } else if (connectionConfig->BannedInSyncReplicaClusters.contains(replicaInfo->ClusterName)) {
                    bannedSyncReplicaIds.push_back(replicaInfo->ReplicaId);
                } else if (triedReplicaIds.contains(replicaInfo->ReplicaId)) {
                    continue;
                } else {
                    inSyncReplicas.push_back(replicaInfo);
                }
            }

            if (inSyncReplicas.empty()) {
                std::vector<TError> replicaErrors;
                if (bannedReplicaTracker) {
                    for (auto bannedReplicaId : bannedSyncReplicaIds) {
                        if (auto error = bannedReplicaTracker->GetReplicaError(bannedReplicaId); !error.IsOK()) {
                            replicaErrors.push_back(std::move(error));
                        }
                    }

                    for (const auto& [_, error] : triedReplicaIds) {
                        replicaErrors.push_back(error);
                    }
                }

                auto error = TError(
                    NTabletClient::EErrorCode::NoInSyncReplicas,
                    "No working in-sync replicas found for table %v",
                    tableInfo->Path)
                    .With("banned_replicas", bannedSyncReplicaIds);
                *error.MutableInnerErrors() = std::move(replicaErrors);
                THROW_ERROR error;
            }

            auto replicaFallbackInfo = GetReplicaFallbackInfo(inSyncReplicas);
            replicaFallbackInfo.OriginalTableSchema = schema;

            resultOrError = WaitFor(replicaFallbackHandler(replicaFallbackInfo));
            if (resultOrError.IsOK()) {
                return resultOrError.Value();
            } else {
                resultOrError.Add("replica_cluster", replicaFallbackInfo.ClusterName);
                resultOrError.Add("replica_path", replicaFallbackInfo.Path);
            }

            YT_TLOG_DEBUG("Fallback to replica failed")
                .With("ReplicaId", replicaFallbackInfo.ReplicaId)
                .With(resultOrError);

            if (bannedReplicaTracker) {
                if (auto banReplicaDirective = TReplicaBanDirective::FromError(resultOrError);
                    banReplicaDirective.Mode == EBanMode::Replica &&
                    banReplicaDirective.ReplicaId == replicaFallbackInfo.ReplicaId)
                {
                    bannedReplicaTracker->BanReplica(replicaFallbackInfo.ReplicaId, resultOrError.Truncate());
                } else {
                    // Do not ban but exclude from current invocation.
                    EmplaceOrCrash(triedReplicaIds, replicaFallbackInfo.ReplicaId, resultOrError.Truncate());
                }
            }
        }

        YT_VERIFY(!resultOrError.IsOK());
        resultOrError.ThrowOnError();
    } else if (tableInfo->IsReplicationLog()) {
        THROW_ERROR_EXCEPTION("Lookup from queue replica is not supported");
    }

    // TODO(sandello): Use code-generated comparer here.
    std::sort(sortedKeys.begin(), sortedKeys.end());
    std::vector<size_t> keyIndexToResultIndex(keys.Size());
    size_t currentResultIndex = 0;

    struct TLookupRowsOutputBufferTag
    { };
    auto outputRowBuffer = New<TRowBuffer>(
        TLookupRowsOutputBufferTag(),
        TChunkedMemoryPool::DefaultStartChunkSize,
        HeavyRequestMemoryUsageTracker_);

    std::vector<TTypeErasedRow> uniqueResultRows;

    struct TBatch
    {
        NObjectClient::TObjectId TabletId;
        NHydra::TRevision MountRevision = NHydra::NullRevision;
        std::vector<TLegacyKey> Keys;
        int OffsetInResult;

        TQueryServiceProxy::TRspMultireadPtr Response;
    };

    std::vector<std::vector<TBatch>> batchesByCells;
    THashMap<TCellId, int> cellIdToBatchIndex;
    std::vector<TCellId> cellIds;

    auto inMemoryMode = EInMemoryMode::None;

    {
        auto itemsBegin = sortedKeys.begin();
        auto itemsEnd = sortedKeys.end();

        int keySize = schema->GetKeyColumnCount();

        itemsBegin = std::lower_bound(
            itemsBegin,
            itemsEnd,
            tableInfo->LowerCapBound.Get(),
            [&] (const auto& item, TLegacyKey pivot) {
                return CompareRows(item.first, pivot, keySize) < 0;
            });

        itemsEnd = std::upper_bound(
            itemsBegin,
            itemsEnd,
            tableInfo->UpperCapBound.Get(),
            [&] (TLegacyKey pivot, const auto& item) {
                return CompareRows(pivot, item.first, keySize) < 0;
            });

        auto nextShardIt = tableInfo->Tablets.begin() + 1;
        for (auto itemsIt = itemsBegin; itemsIt != itemsEnd;) {
            YT_VERIFY(!tableInfo->Tablets.empty());

            // Run binary search to find the relevant tablets.
            nextShardIt = std::upper_bound(
                nextShardIt,
                tableInfo->Tablets.end(),
                itemsIt->first,
                [&] (TLegacyKey key, const TTabletInfoPtr& tabletInfo) {
                    return CompareRows(key, tabletInfo->PivotKey.Get(), keySize) < 0;
                });

            const auto& startShard = *(nextShardIt - 1);
            auto nextPivotKey = (nextShardIt == tableInfo->Tablets.end())
                ? tableInfo->UpperCapBound
                : (*nextShardIt)->PivotKey;

            // Binary search to reduce expensive row comparisons
            auto endItemsIt = std::lower_bound(
                itemsIt,
                itemsEnd,
                nextPivotKey.Get(),
                [&] (const auto& item, TLegacyKey pivot) {
                    return CompareRows(item.first, pivot) < 0;
                });

            ValidateTabletMountedOrFrozen(tableInfo, startShard);

            auto [it, emplaced] = cellIdToBatchIndex.emplace(startShard->CellId, batchesByCells.size());
            if (emplaced) {
                batchesByCells.emplace_back();
                cellIds.push_back(it->first);
            }

            TBatch batch;
            batch.TabletId = startShard->TabletId;
            batch.MountRevision = startShard->MountRevision;
            batch.OffsetInResult = currentResultIndex;

            // Take an arbitrary one; these are all the same.
            inMemoryMode = startShard->InMemoryMode;

            std::vector<TLegacyKey> rows;
            rows.reserve(endItemsIt - itemsIt);
            auto rowsGuard = TMemoryUsageTrackerGuard::TryAcquire(
                HeavyRequestMemoryUsageTracker_,
                rows.capacity() * sizeof(TLegacyKey))
                .ValueOrThrow();

            while (itemsIt != endItemsIt) {
                auto key = itemsIt->first;
                rows.push_back(key);

                do {
                    keyIndexToResultIndex[itemsIt->second] = currentResultIndex;
                    ++itemsIt;
                } while (itemsIt != endItemsIt && itemsIt->first == key);
                ++currentResultIndex;
            }

            batch.Keys = std::move(rows);
            batchesByCells[it->second].push_back(std::move(batch));
        }
    }

    using TEncoder = std::function<std::vector<TSharedRef>(const std::vector<NTableClient::TUnversionedRow>&)>;
    using TDecoder = std::function<NTableClient::TTypeErasedRow(NTableClient::IWireProtocolReader*)>;

    TEncoder boundEncoder = std::bind(encoderWithMapping, remappedColumnFilter, std::placeholders::_1);
    TDecoder boundDecoder = std::bind(decoderWithMapping, resultSchemaData, std::placeholders::_1);

    auto* codec = NCompression::GetCodec(connectionConfig->LookupRowsRequestCodec);

    auto cellDescriptorsByPeer = GroupCellDescriptorsByPeer(Connection_, cellIds);

    const auto& networks = Connection_->GetNetworks();

    std::vector<TFuture<TQueryServiceProxy::TRspMultireadPtr>> multireadFutures;
    multireadFutures.reserve(cellDescriptorsByPeer.size());

    auto readSessionId = TReadSessionId::Create();

    for (const auto& cellDescriptors : cellDescriptorsByPeer) {
        auto channel = CreateTabletReadChannel(
            ChannelFactory_,
            *cellDescriptors[0],
            options,
            networks);

        auto timeout = options.Timeout.value_or(connectionConfig->DefaultLookupRowsTimeout);
        if (options.EnablePartialResult) {
            timeout -= connectionConfig->LookupRowsRequestTimeoutSlack;
        }
        if (timeout == TDuration::Zero()) {
            TError error(NYT::EErrorCode::Timeout, "Multiread request timed out before being run");
            multireadFutures.push_back(MakeFuture<TQueryServiceProxy::TRspMultireadPtr>(error));
            continue;
        }

        TQueryServiceProxy proxy(channel);
        proxy.SetDefaultTimeout(timeout);
        proxy.SetDefaultAcknowledgementTimeout(std::nullopt);

        auto req = proxy.Multiread();
        req->SetMultiplexingBand(options.MultiplexingBand);
        req->set_request_codec(ToProto(connectionConfig->LookupRowsRequestCodec));
        req->set_response_codec(ToProto(connectionConfig->LookupRowsResponseCodec));
        req->set_timestamp(ToProto(options.Timestamp));
        req->set_retention_timestamp(ToProto(options.RetentionTimestamp));
        req->set_enable_partial_result(options.EnablePartialResult);
        if (options.UseLookupCache) {
            req->set_use_lookup_cache(*options.UseLookupCache);
        }
        ToProto(req->mutable_versioned_read_options(), options.VersionedReadOptions);

        if (inMemoryMode == EInMemoryMode::None) {
            if (auto timeout = connectionConfig->LookupRowsExtMemoryLoggingSuppressionTimeout) {
                req->Header().set_logging_suppression_timeout(ToProto(*timeout));
            }
        } else {
            req->Header().set_uncancelable(true);
            if (auto timeout = connectionConfig->LookupRowsInMemoryLoggingSuppressionTimeout) {
                req->Header().set_logging_suppression_timeout(ToProto(*timeout));
            }
        }

        if (retentionConfig) {
            ToProto(req->mutable_retention_config(), retentionConfig);
        }

        for (const auto& cellDescriptor : cellDescriptors) {
            auto cellId = cellDescriptor->CellId;
            int batchIndex = cellIdToBatchIndex[cellId];
            for (const auto& batch : batchesByCells[batchIndex]) {
                ToProto(req->add_cell_ids(), cellId);
                ToProto(req->add_tablet_ids(), batch.TabletId);
                req->add_mount_revisions(ToProto(batch.MountRevision));
                auto requestData = codec->Compress(boundEncoder(batch.Keys));
                req->Attachments().push_back(requestData);
            }
        }

        auto* ext = req->Header().MutableExtension(NQueryClient::NProto::TReqMultireadExt::req_multiread_ext);
        ext->set_in_memory_mode(ToProto(inMemoryMode));
        ext->set_has_hunk_columns(resultSchema->HasHunkColumns());

        auto* executeExt = req->Header().MutableExtension(NQueryClient::NProto::TReqExecuteExt::req_execute_ext);
        if (options.ExecutionPool) {
            executeExt->set_execution_pool(*options.ExecutionPool);
        }
        executeExt->set_execution_tag(ToString(readSessionId));

        multireadFutures.push_back(req->Invoke());
    }

    auto results = WaitFor(AllSet(std::move(multireadFutures)))
        .ValueOrThrow();

    if (!options.EnablePartialResult) {
        int failedSubrequestCount = 0;
        for (int channelIndex = 0; channelIndex < std::ssize(results); ++channelIndex) {
            if (!results[channelIndex].IsOK()) {
                ++failedSubrequestCount;
            }
        }
        if (failedSubrequestCount > 0) {
            if (options.DetailedProfilingInfo) {
                options.DetailedProfilingInfo->WastedSubrequestCount += std::ssize(results) - failedSubrequestCount;
            }

            // If all failed subrequests contain redirection errors and partial result is not
            // requested, throw them as a single combined error so that the mount cache can patch
            // all affected tablets in one shot. Otherwise, prioritize a non-redirection error so
            // that regular mount cache invalidation is performed.
            std::vector<TError> redirectionErrors;
            std::optional<TError> nonRedirectionError;
            for (const auto& result : results) {
                if (result.IsOK()) {
                    continue;
                }

                if (result.FindMatching(NTabletClient::EErrorCode::TabletServantIsNotActive) ||
                    result.FindMatching(NTabletClient::EErrorCode::TabletResharded))
                {
                    redirectionErrors.push_back(result);
                } else if (!nonRedirectionError) {
                    nonRedirectionError = result;
                }
            }

            if (!redirectionErrors.empty() && !nonRedirectionError) {
                if (redirectionErrors.size() == 1) {
                    redirectionErrors[0].ThrowOnError();
                } else {
                    THROW_ERROR_EXCEPTION("Some lookup subrequests failed because tablet metadata changed")
                        .With(redirectionErrors);
                }
            }

            if (nonRedirectionError) {
                nonRedirectionError->ThrowOnError();
            }
        }
    }

    uniqueResultRows.resize(currentResultIndex, TTypeErasedRow{nullptr});

    auto* responseCodec = NCompression::GetCodec(connectionConfig->LookupRowsResponseCodec);

    TLookupRowsResult<IRowset> lookupResult;

    for (int channelIndex = 0; channelIndex < std::ssize(results); ++channelIndex) {
        if (options.EnablePartialResult && !results[channelIndex].IsOK()) {
            int batchOffset = 0;
            for (const auto& cellDescriptor : cellDescriptorsByPeer[channelIndex]) {
                auto cellId = cellDescriptor->CellId;
                const auto& batches = batchesByCells[cellIdToBatchIndex[cellId]];
                for (const auto& batch : batches) {
                    for (int index = 0; index < std::ssize(batch.Keys); ++index) {
                        lookupResult.UnavailableKeyIndexes.push_back(batch.OffsetInResult + index);
                    }
                }
                batchOffset += ssize(batches);
            }
            continue;
        }

        const auto& result = results[channelIndex].ValueOrThrow();
        int batchOffset = 0;
        for (const auto& cellDescriptor : cellDescriptorsByPeer[channelIndex]) {
            auto cellId = cellDescriptor->CellId;
            const auto& batches = batchesByCells[cellIdToBatchIndex[cellId]];
            for (int localBatchIndex = 0; localBatchIndex < std::ssize(batches); ++localBatchIndex) {
                const auto& batch = batches[localBatchIndex];
                const auto& attachment = result->Attachments()[batchOffset + localBatchIndex];
                if (options.EnablePartialResult && attachment.Empty()) {
                    for (int index = 0; index < std::ssize(batch.Keys); ++index) {
                        lookupResult.UnavailableKeyIndexes.push_back(batch.OffsetInResult + index);
                    }
                    continue;
                }

                auto responseData = responseCodec->Decompress(attachment);
                auto responseDataGuard = TMemoryUsageTrackerGuard::TryAcquire(
                    HeavyRequestMemoryUsageTracker_,
                    responseData.Size())
                    .ValueOrThrow();

                auto reader = CreateWireProtocolReader(responseData, outputRowBuffer);
                for (int index = 0; index < std::ssize(batch.Keys); ++index) {
                    uniqueResultRows[batch.OffsetInResult + index] = boundDecoder(reader.get());
                }
            }
            batchOffset += std::ssize(batches);
        }
    }

    if (!remappedColumnFilter.IsUniversal()) {
        RemapValueIds(TRow(), uniqueResultRows, BuildResponseIdMapping(remappedColumnFilter));
    }

    std::vector<TTypeErasedRow> resultRows;
    resultRows.resize(keys.Size());
    for (int index = 0; index < std::ssize(keys); ++index) {
        resultRows[index] = uniqueResultRows[keyIndexToResultIndex[index]];
    }

    if (!options.KeepMissingRows) {
        resultRows.erase(
            std::remove_if(
                resultRows.begin(),
                resultRows.end(),
                [] (TTypeErasedRow row) {
                    return !static_cast<bool>(row);
                }),
            resultRows.end());
    }

    Sort(lookupResult.UnavailableKeyIndexes);
    lookupResult.Rowset = CreateRowset(
        resultSchema,
        ReinterpretCastRange<TRow>(MakeSharedRange(std::move(resultRows), std::move(outputRowBuffer))));
    return lookupResult;
}

TSelectRowsResult TClient::DoSelectRows(
    const std::string& queryString,
    const TSelectRowsOptions& options)
{
    return CallAndRetryIfMetadataCacheIsInconsistent(
        GetNativeConnection(),
        options.DetailedProfilingInfo,
        Logger,
        [&] {
            return DoSelectRowsOnce(queryString, options);
        });
}

TDuration TClient::CheckPermissionsForQuery(
    const TPlanFragment& fragment,
    const TSelectRowsOptions& options,
    const ITableMountCachePtr& tableMountCache)
{
    NProfiling::TWallTimer timer;

    std::vector<NSecurityClient::TPermissionKey> permissionKeys;

    auto addTableForPermissionCheck = [&] (TTableId id, const TMappedSchema& schema) {
        std::vector<std::string> columns;
        columns.reserve(schema.Mapping.size());
        for (const auto& columnDescriptor : schema.Mapping) {
            columns.push_back(schema.Original->Columns()[columnDescriptor.Index].Name());
        }
        permissionKeys.push_back(NSecurityClient::TPermissionKey{
            .Path = FromObjectId(id),
            .User = Options_.GetAuthenticatedUser(),
            .Permission = EPermission::Read,
            .Columns = std::move(columns),
        });
    };

    auto addHierarchicalJoinTables = [&] (const std::vector<TConstHierarchicalJoinClausePtr>& joins) {
        for (const auto& join : joins) {
            addTableForPermissionCheck(join->ForeignObjectId, join->ForeignTableSchema);
        }
    };

    std::function<void(const TPlanFragment&)> grabTablesFromQueryForPermissionCheck = [&] (const TPlanFragment& fragment) {
        if (fragment.SubqueryFragment) {
            grabTablesFromQueryForPermissionCheck(*fragment.SubqueryFragment);
        } else if (fragment.UnionAllQuery) {
            for (const auto& fragment : fragment.UnionAllQuery->SubqueryFragments) {
                grabTablesFromQueryForPermissionCheck(*fragment);
            }
        } else {
            addTableForPermissionCheck(fragment.DataSource.ObjectId, fragment.Query->Schema);
        }
        for (const auto& joinClause : fragment.Query->JoinClauses) {
            if (joinClause->ArrayExpressions.empty()) {
                addTableForPermissionCheck(joinClause->ForeignObjectId, joinClause->Schema);
            }
        }
        addHierarchicalJoinTables(fragment.Query->HierarchicalJoinsInWhereClause);
        addHierarchicalJoinTables(fragment.Query->HierarchicalJoinsBeforeGroupBy);
        addHierarchicalJoinTables(fragment.Query->HierarchicalJoinsAfterGroupBy);
    };

    grabTablesFromQueryForPermissionCheck(fragment);

    timer.Restart();
    const auto& permissionCache = Connection_->GetPermissionCache();
    auto permissionCheckErrors = WaitFor(permissionCache->GetMany(permissionKeys))
        .ValueOrThrow();
    YT_VERIFY(permissionKeys.size() == permissionCheckErrors.size());

    for (int index = 0; index < std::ssize(permissionKeys); ++index) {
        auto& error = permissionCheckErrors[index];
        if (error.IsOK() || error.FindMatching(NYTree::EErrorCode::ResolveError)) {
            continue;
        }

        const auto& key = permissionKeys[index];
        auto tableInfoOrError = WaitForFast(tableMountCache->GetTableInfo(key.Path));
        if (tableInfoOrError.IsOK()) {
            const auto& tableInfo = tableInfoOrError.Value();
            if (tableInfo->UpstreamReplicaId) {
                error.Add("replica_path", tableInfo->PhysicalPath);
            }
        }

        error.ThrowOnError();
    }

    if (options.ExecutionPool) {
        auto key = NSecurityClient::TPermissionKey{
            .Path = TYPath::Join(QueryPoolsPath, '/', NYPath::ToYPathLiteral(*options.ExecutionPool)),
            .User = Options_.GetAuthenticatedUser(),
            .Permission = EPermission::Use,
        };

        auto permissionOrError = WaitFor(Connection_->GetQueryPoolPermissionCache()->Get(key));
        if (!permissionOrError.IsOK() && !permissionOrError.FindMatching(NYTree::EErrorCode::ResolveError)) {
            THROW_ERROR_EXCEPTION("Cannot use query pool %Qv",
                *options.ExecutionPool)
                .With(std::move(permissionOrError));
        }
    }

    return timer.GetElapsedTime();
}

namespace {

////////////////////////////////////////////////////////////////////////////////

int GetHyperLogLogPrecision(std::optional<int> inputPrecision)
{
    static constexpr int MinHyperLogLogPrecision = 7;
    static constexpr int MaxHyperLogLogPrecision = 14;
    static constexpr int DefaultHyperLogLogPrecision = MaxHyperLogLogPrecision;

    if (!inputPrecision.has_value()) {
        return DefaultHyperLogLogPrecision;
    }

    THROW_ERROR_EXCEPTION_IF(
        *inputPrecision < MinHyperLogLogPrecision || *inputPrecision > MaxHyperLogLogPrecision,
        "HyperLogLog precision must be from %v to %v",
        MinHyperLogLogPrecision,
        MaxHyperLogLogPrecision);

    return *inputPrecision;
}

////////////////////////////////////////////////////////////////////////////////

TQueryOptions GetQueryOptions(const TSelectRowsOptions& options, const TConnectionDynamicConfigPtr& config, const TQueryEngineDynamicConfigPtr& queryConfig)
{
    TQueryOptions queryOptions;

    bool useOrderByInJoinSubqueriesDefault = false;
    auto statisticsAggregationDefault = EStatisticsAggregation::DepthOmitNode;
    bool enableParallelizeUnorderedGroupByDefault = false;
    if (queryConfig) {
        useOrderByInJoinSubqueriesDefault = queryConfig->UseOrderByInJoinSubqueries.value_or(
            useOrderByInJoinSubqueriesDefault);

        statisticsAggregationDefault = queryConfig->StatisticsAggregation.value_or(
            statisticsAggregationDefault);

        queryOptions.TruncatedQueryLengthForTracing = queryConfig->TruncatedQueryLengthForTracing;
        queryOptions.PrefetchJoinTables = queryConfig->PrefetchJoinTables.value_or(false);
        queryOptions.JoinCacheSize = queryConfig->JoinCacheSize;

        enableParallelizeUnorderedGroupByDefault = queryConfig->EnableParallelizeUnorderedGroupBy.value_or(
            enableParallelizeUnorderedGroupByDefault);
    }

    queryOptions.RangeExpansionLimit = options.RangeExpansionLimit;
    queryOptions.VerboseLogging = options.VerboseLogging;

    queryOptions.TimestampRange.Timestamp = options.Timestamp;
    queryOptions.TimestampRange.RetentionTimestamp = options.RetentionTimestamp;
    queryOptions.NewRangeInference = config->DisableNewRangeInference
        ? false
        : options.NewRangeInference;
    queryOptions.AdaptiveOrderedSchemafulReader = !config->DisableAdaptiveOrderedSchemafulReader;
    queryOptions.ExecutionBackend = config->AllowWebAssembly
        ? options.ExecutionBackend.value_or(EExecutionBackend::Native)
        : EExecutionBackend::Native;

    {
        queryOptions.OptimizationLevel = EOptimizationLevel::Default;

        if (queryConfig && queryConfig->OptimizationLevel.has_value()) {
            queryOptions.OptimizationLevel = *queryConfig->OptimizationLevel;
        }

        if (options.OptimizationLevel) {
            queryOptions.OptimizationLevel = *options.OptimizationLevel;
        }
    }

    if (queryConfig && queryConfig->AllowUdfObjectCodeCache.has_value()) {
        queryOptions.AllowUdfObjectCodeCache = *queryConfig->AllowUdfObjectCodeCache;
    }

    queryOptions.EnableCodeCache = options.EnableCodeCache;
    queryOptions.MaxSubqueries = options.MaxSubqueries;
    queryOptions.MinRowCountPerSubquery = options.MinRowCountPerSubquery;
    queryOptions.WorkloadDescriptor = options.WorkloadDescriptor;
    queryOptions.InputRowLimit = options.InputRowLimit.value_or(
        config->DefaultInputRowLimit);
    queryOptions.OutputRowLimit = options.OutputRowLimit.value_or(
        config->DefaultOutputRowLimit);
    queryOptions.AllowFullScan = options.AllowFullScan;
    queryOptions.MemoryLimitPerNode = options.MemoryLimitPerNode;
    queryOptions.ExecutionPool = options.ExecutionPool;
    queryOptions.Deadline = options.Timeout.value_or(config->DefaultSelectRowsTimeout)
        .ToDeadLine();
    queryOptions.SuppressAccessTracking = options.SuppressAccessTracking;
    queryOptions.UseCanonicalNullRelations = options.UseCanonicalNullRelations;
    queryOptions.MergeVersionedRows = options.MergeVersionedRows;
    queryOptions.UseLookupCache = options.UseLookupCache;
    queryOptions.RowsetProcessingBatchSize = options.RowsetProcessingBatchSize.value_or(DefaultRowsetProcessingBatchSize);
    queryOptions.WriteRowsetSize = options.WriteRowsetSize.value_or(DefaultWriteRowsetSize);
    queryOptions.MaxJoinBatchSize = options.MaxJoinBatchSize.value_or(DefaultMaxJoinBatchSize);
    queryOptions.UseOrderByInJoinSubqueries = options.UseOrderByInJoinSubqueries.value_or(
        useOrderByInJoinSubqueriesDefault);
    queryOptions.StatisticsAggregation = options.StatisticsAggregation.value_or(
        statisticsAggregationDefault);
    queryOptions.ReadFrom = options.ReadFrom;
    queryOptions.EnableParallelizeUnorderedGroupBy = options.EnableParallelizeUnorderedGroupBy.value_or(
        enableParallelizeUnorderedGroupByDefault);
    queryOptions.AllowReverseScanForOrderBy = queryConfig
        ? queryConfig->AllowReverseScanForOrderBy.value_or(false)
        : false;
    if (queryConfig) {
        queryOptions.MaxJitStackFrameSize = queryConfig->MaxJitStackFrameSize;
    }

    THROW_ERROR_EXCEPTION_UNLESS(queryOptions.RowsetProcessingBatchSize > 0,
        "Expected \"rowset_processing_batch_size\" > 0, found %v",
        queryOptions.RowsetProcessingBatchSize);

    THROW_ERROR_EXCEPTION_UNLESS(queryOptions.WriteRowsetSize > 0,
        "Expected \"write_rowset_size\" > 0, found %v",
        queryOptions.WriteRowsetSize);

    THROW_ERROR_EXCEPTION_UNLESS(queryOptions.MaxJoinBatchSize > 0,
        "Expected \"max_join_batch_size\" > 0, found %v",
        queryOptions.MaxJoinBatchSize);

    return queryOptions;
}

////////////////////////////////////////////////////////////////////////////////

bool HeavyRangeInferenceImprovesJoinSubquery(
    const TConstJoinClausePtr& joinClause,
    const TQueryOptions& queryOptions,
    const IMemoryChunkProviderPtr& memoryChunkProvider,
    const IColumnEvaluatorCachePtr& columnEvaluatorCache,
    const NLogging::TLogger& Logger)
{
    if (!joinClause->Predicate) {
        return false;
    }

    struct TAllowHeavyRangeInferenceInJoinsBufferTag { };
    auto buffer = New<TRowBuffer>(TAllowHeavyRangeInferenceInJoinsBufferTag(), memoryChunkProvider);

    TUnversionedRowBuilder rowBuilder;
    for (i64 index = 0; index < std::ssize(joinClause->ForeignEquations); ++index) {
        rowBuilder.AddValue(MakeUnversionedNullValue(index));
    }
    auto dummyRows = std::vector<TRow>{buffer->CaptureRow(rowBuilder.GetRow())};

    auto inExpression = New<TInExpression>(
        joinClause->ForeignEquations,
        MakeSharedRange(std::move(dummyRows), buffer));

    auto subquery = joinClause->GetJoinSubquery();

    subquery->WhereClause = subquery->WhereClause
        ? MakeAndExpression(inExpression, subquery->WhereClause)
        : inExpression;

    YT_TLOG_DEBUG("Created subquery for range optimization")
        .With("Subquery", InferName(subquery));

    auto inferredResult = InferRanges(
        columnEvaluatorCache,
        subquery,
        NQueryClient::TDataSource{
            .ObjectId = joinClause->ForeignObjectId,
            .Ranges = MakeSharedRange(
                TRowRanges{{
                    buffer->CaptureRow(MinKey().Get()),
                    buffer->CaptureRow(MaxKey().Get()),
                }},
                buffer),
        },
        queryOptions,
        buffer,
        memoryChunkProvider,
        Logger);

    for (const auto& range : inferredResult.first.Ranges) {
        bool isFullScan =
            CompareRows(range.first, MinKey().Get()) <= 0 &&
            CompareRows(range.second, MaxKey().Get()) == 0;

        if (isFullScan) {
            return false;
        }
    }

    return true;
}

} // namespace

TSelectRowsResult TClient::DoSelectRowsOnce(
    const std::string& queryString,
    const TSelectRowsOptions& options)
{
    if (options.RetentionTimestamp > options.Timestamp) {
        THROW_ERROR_EXCEPTION("Retention timestamp cannot be greater than read timestamp")
            .With("retention_timestamp", options.RetentionTimestamp)
            .With("timestamp", options.Timestamp);
    }

    auto parsedQuery = ParseSource(
        queryString,
        EParseMode::Query,
        options.PlaceholderValues,
        options.SyntaxVersion);

    auto dynamicConfig = GetNativeConnection()->GetConfig();

    auto* astQuery = &std::get<NAst::TQuery>(parsedQuery->AstHead.Ast);

    auto mainTable = NAst::GetMainTablePath(*astQuery);

    auto mountCache = CreateStickyCache(Connection_->GetTableMountCache());
    auto tableInfos = WaitForFast(AllSucceeded(GetQueryTableInfos(
        astQuery,
        mountCache,
        /*omitIndex*/ false,
        /*allowMissingIndex*/ true)))
        .ValueOrThrow();

    if (const auto& accessLogger = Connection_->TryGetAccessLoggerIfEnabled()) {
        for (const auto& tableInfo : tableInfos) {
            if (!tableInfo) {
                continue;
            }

            accessLogger->LogAccess({
                .User = Options_.GetAuthenticatedUser(),
                .TableId = tableInfo->TableId,
                .TablePath = tableInfo->Path,
                .Method = "SelectRows",
            });
        }
    }

    TransformWithIndexStatement(
        astQuery,
        mountCache,
        Connection_->FindReplicationCardCache(),
        &parsedQuery->AstHead);

    auto replicaStatusCache = GetNativeConnection()->GetTableReplicaSynchronicityCache();
    auto pickReplicaSession = CreatePickReplicaSession(
        astQuery,
        GetNativeConnection(),
        mountCache,
        replicaStatusCache,
        options,
        dynamicConfig->EnableReadFromInSyncAsyncReplicas
            ? options.Timestamp
            : SyncLastCommittedTimestamp);

    if (pickReplicaSession->IsFallbackRequired()) {
        return std::get<TSelectRowsResult>(pickReplicaSession->Execute(
            [&] (
                const std::string& clusterName,
                const std::string& patchedQuery,
                const TSelectRowsOptionsBase& baseOptions)
            {
                auto mutableOptions = options;
                static_cast<TSelectRowsOptionsBase&>(mutableOptions) = baseOptions;

                return WaitFor(GetOrCreateReplicaClient(clusterName)->SelectRows(patchedQuery, mutableOptions))
                    .ValueOrThrow();
            }));
    }

    auto singletonsConfig = TSingletonManager::GetDynamicConfig();
    auto queryEngineConfig = singletonsConfig ? singletonsConfig->GetSingletonConfig<TQueryEngineDynamicConfig>() : nullptr;
    auto queryOptions = GetQueryOptions(options, dynamicConfig, queryEngineConfig);
    queryOptions.ReadSessionId = TReadSessionId::Create();

    auto memoryChunkProvider = MemoryProvider_->GetOrCreateProvider(
        ToString(queryOptions.ReadSessionId),
        options.MemoryLimitPerNode,
        HeavyRequestMemoryUsageTracker_);

    auto queryPreparer = New<TQueryPreparer>(
        mountCache,
        Connection_->GetInvoker(),
        options.UdfRegistryPath ? *options.UdfRegistryPath : dynamicConfig->UdfRegistryPath,
        FunctionRegistry_.Get(),
        options.VersionedReadOptions,
        options.DetailedProfilingInfo,
        options.ExpectedTableSchemas);

    auto requestFeatureFlags = MostFreshFeatureFlags();

    bool allowUnorderedGroupByWithLimit = requestFeatureFlags.GroupByWithLimitIsUnordered &&
        dynamicConfig->GroupByWithLimitIsUnordered;

    auto fragment = PreparePlanFragment(
        queryPreparer.Get(),
        parsedQuery->Source,
        *astQuery,
        parsedQuery->AstHead,
        TPreparePlanFragmentOptions{
            .SyntaxVersion = options.SyntaxVersion,
            .BuilderVersion = options.ExpressionBuilderVersion.value_or(
                queryEngineConfig
                    ? queryEngineConfig->ExpressionBuilderVersion.value_or(1)
                    : 1),
            .ExecutionBackend = queryOptions.ExecutionBackend,
            .ShouldRewriteCardinalityIntoHyperLogLog = queryEngineConfig
                ? queryEngineConfig->RewriteCardinalityIntoHyperLogLogWithPrecision.value_or(false)
                : false,
            .HyperLogLogPrecision = GetHyperLogLogPrecision(options.HyperLogLogPrecision),
            .AllowJoinWithAsyncLastCommittedTimestampIfRequireSyncReplicaIsFalse = queryEngineConfig
                ? queryEngineConfig->AllowJoinWithAsyncLastCommittedTimestampIfRequireSyncReplicaIsFalse.value_or(false)
                : false,
            .AllowReverseScanForOrderBy = queryEngineConfig
                ? queryEngineConfig->AllowReverseScanForOrderBy.value_or(false)
                : false,
            .MaxProjectionCount = queryEngineConfig
                ? queryEngineConfig->MaxProjectionCount
                : DefaultMaxProjectionCount,
            // COMPAT(dtorilov): Remove after 26.2.
            .EnableScalarSubqueryOrderByAndLimit = queryEngineConfig
                ? queryEngineConfig->EnableScalarSubqueryOrderByAndLimit.value_or(false)
                : false,
            .AllowUnorderedGroupByWithLimit = allowUnorderedGroupByWithLimit,
            .MergeVersionedRows = options.MergeVersionedRows,
        },
        HeavyRequestMemoryUsageTracker_);

    const auto& query = fragment->Query;

    THROW_ERROR_EXCEPTION_IF(
        query->GetTableSchema()->HasComputedColumns() && options.UseCanonicalNullRelations,
        "Currently queries with canonical null relations aren't allowed on tables with computed columns");

    bool allowHeavyRangeInferenceInJoins = queryEngineConfig
        ? queryEngineConfig->AllowHeavyRangeInferenceInJoins.value_or(false)
        : false;

    for (size_t index = 0; index < query->JoinClauses.size(); ++index) {
        if (!query->JoinClauses[index]->ArrayExpressions.empty()) {
            continue;
        }

        if (query->JoinClauses[index]->ForeignKeyPrefix != 0) {
            continue;
        }

        if (options.AllowJoinWithoutIndex) {
            continue;
        }

        if (allowHeavyRangeInferenceInJoins) {
            bool heavyRangeInferenceImprovesJoinSubquery = HeavyRangeInferenceImprovesJoinSubquery(
                query->JoinClauses[index],
                queryOptions,
                memoryChunkProvider,
                GetNativeConnection()->GetColumnEvaluatorCache(),
                Logger);

            if (heavyRangeInferenceImprovesJoinSubquery) {
                continue;
            }
        }

        const auto& ast = std::get<NAst::TQuery>(parsedQuery->AstHead.Ast);
        THROW_ERROR_EXCEPTION("Foreign table key is not used in the join clause; "
            "the query is inefficient, consider rewriting it")
            .With("source", NAst::FormatJoin(std::get<NAst::TJoin>(ast.Joins[index])));
    }

    auto permissionCacheWaitTime = CheckPermissionsForQuery(*fragment, options, mountCache);

    if (options.DetailedProfilingInfo) {
        auto mainTableMountInfo = WaitForFast(mountCache->GetTableInfo(mainTable))
            .ValueOrThrow();
        auto enableDetailedProfiling = mainTableMountInfo->EnableDetailedProfiling;

        if (enableDetailedProfiling) {
            options.DetailedProfilingInfo->EnableDetailedTableProfiling = true;
            options.DetailedProfilingInfo->TablePath = mainTable;
            options.DetailedProfilingInfo->MountCacheWaitTime += mountCache->GetWaitTime();
            options.DetailedProfilingInfo->PermissionCacheWaitTime += permissionCacheWaitTime;
        }
    }

    queryOptions.AllowUnorderedGroupByWithLimit = allowUnorderedGroupByWithLimit;

    IUnversionedRowsetWriterPtr writer;
    TFuture<IUnversionedRowsetPtr> asyncRowset;
    std::tie(writer, asyncRowset) = CreateSchemafulRowsetWriter(query->GetTableSchema(/*castToQLType*/ !options.UseOriginalTableSchema));

    auto queryExecutor = CreateQueryExecutor(
        memoryChunkProvider,
        HeavyRequestMemoryUsageTracker_,
        GetNativeConnection(),
        GetNativeConnection()->GetColumnEvaluatorCache(),
        GetNativeConnection()->GetQueryEvaluator(),
        ChannelFactory_,
        FunctionImplCache_.Get());

    auto statistics = queryExecutor->Execute(
        *fragment,
        queryPreparer->GetExternalCGInfo(),
        writer,
        queryOptions,
        requestFeatureFlags);

    statistics.MemoryUsage.Set(memoryChunkProvider->GetMaxAllocated(), queryOptions.StatisticsAggregation);

    auto rowset = WaitFor(asyncRowset)
        .ValueOrThrow();

    if (options.FailOnIncompleteResult) {
        if (statistics.IncompleteInput) {
            THROW_ERROR_EXCEPTION(
                NTabletClient::EErrorCode::QueryInputRowCountLimitExceeded,
                "Query terminated prematurely due to excessive input; "
                "consider rewriting your query or changing input limit")
                .With("input_row_limit", queryOptions.InputRowLimit);
        }
        if (statistics.IncompleteOutput) {
            THROW_ERROR_EXCEPTION(
                NTabletClient::EErrorCode::QueryOutputRowCountLimitExceeded,
                "Query terminated prematurely due to excessive output; "
                "consider rewriting your query or changing output limit")
                .With("output_row_limit", queryOptions.OutputRowLimit);
        }
    }

    return TSelectRowsResult{rowset, statistics};
}

NYson::TYsonString TClient::DoExplainQuery(
    const std::string& queryString,
    const TExplainQueryOptions& options)
{
    auto parsedQuery = ParseSource(
        queryString,
        EParseMode::Query,
        /*placeholderValues*/ {},
        options.SyntaxVersion);

    auto cache = CreateStickyCache(Connection_->GetTableMountCache());

    auto* astQuery = &std::get<NAst::TQuery>(parsedQuery->AstHead.Ast);

    auto mountCache = CreateStickyCache(Connection_->GetTableMountCache());

    auto dynamicConfig = GetNativeConnection()->GetConfig();
    auto singletonsConfig = TSingletonManager::GetDynamicConfig();
    auto queryEngineConfig = singletonsConfig ? singletonsConfig->GetSingletonConfig<TQueryEngineDynamicConfig>() : nullptr;

    TransformWithIndexStatement(
        astQuery,
        cache,
        Connection_->FindReplicationCardCache(),
        &parsedQuery->AstHead);

    auto replicaStatusCache = Connection_->GetTableReplicaSynchronicityCache();
    auto pickReplicaSession = CreatePickReplicaSession(
        astQuery,
        GetNativeConnection(),
        mountCache,
        replicaStatusCache,
        options,
        dynamicConfig->EnableReadFromInSyncAsyncReplicas
            ? options.Timestamp
            : SyncLastCommittedTimestamp);

    if (pickReplicaSession->IsFallbackRequired()) {
        return std::get<NYson::TYsonString>(pickReplicaSession->Execute(
            [this, options] (
                const std::string& clusterName,
                const std::string& patchedQuery,
                const TSelectRowsOptionsBase& baseOptions)
            {
                auto mutableOptions = options;
                static_cast<TSelectRowsOptionsBase&>(mutableOptions) = baseOptions;

                return WaitFor(GetOrCreateReplicaClient(clusterName)->ExplainQuery(patchedQuery, mutableOptions))
                    .ValueOrThrow();
            }));
    }

    auto udfRegistryPath = options.UdfRegistryPath
        ? *options.UdfRegistryPath
        : dynamicConfig->UdfRegistryPath;

    auto queryPreparer = New<TQueryPreparer>(
        cache,
        Connection_->GetInvoker(),
        udfRegistryPath,
        FunctionRegistry_.Get(),
        options.VersionedReadOptions);

    auto requestFeatureFlags = MostFreshFeatureFlags();

    bool allowUnorderedGroupByWithLimit = requestFeatureFlags.GroupByWithLimitIsUnordered && GetNativeConnection()
        ->GetConfig()
        ->GroupByWithLimitIsUnordered;

    auto fragment = PreparePlanFragment(
        queryPreparer.Get(),
        parsedQuery->Source,
        *astQuery,
        parsedQuery->AstHead,
        TPreparePlanFragmentOptions{
            .SyntaxVersion = options.SyntaxVersion,
            .BuilderVersion = options.ExpressionBuilderVersion.value_or(
                queryEngineConfig
                    ? queryEngineConfig->ExpressionBuilderVersion.value_or(1)
                    : 1),
            .ExecutionBackend = EExecutionBackend::Native, // TODO(dtorilov): Support WebAssembly in ExplainQuery.
            .ShouldRewriteCardinalityIntoHyperLogLog = queryEngineConfig
                ? queryEngineConfig->RewriteCardinalityIntoHyperLogLogWithPrecision.value_or(false)
                : false,
            .HyperLogLogPrecision = GetHyperLogLogPrecision(options.HyperLogLogPrecision),
            .AllowJoinWithAsyncLastCommittedTimestampIfRequireSyncReplicaIsFalse = queryEngineConfig
                ? queryEngineConfig->AllowJoinWithAsyncLastCommittedTimestampIfRequireSyncReplicaIsFalse.value_or(false)
                : false,
            .AllowReverseScanForOrderBy = queryEngineConfig
                ? queryEngineConfig->AllowReverseScanForOrderBy.value_or(false)
                : false,
            .MaxProjectionCount = queryEngineConfig
                ? queryEngineConfig->MaxProjectionCount
                : DefaultMaxProjectionCount,
            // COMPAT(dtorilov): Remove after 26.2.
            .EnableScalarSubqueryOrderByAndLimit = queryEngineConfig
                ? queryEngineConfig->EnableScalarSubqueryOrderByAndLimit.value_or(false)
                : false,
            .AllowUnorderedGroupByWithLimit = allowUnorderedGroupByWithLimit,
            .MergeVersionedRows = options.MergeVersionedRows,
        },
        HeavyRequestMemoryUsageTracker_);

    auto memoryChunkProvider = MemoryProvider_->GetOrCreateProvider(
        ToString(TReadSessionId::Create()),
        ExplainQueryMemoryLimit,
        HeavyRequestMemoryUsageTracker_);

    return BuildExplainQueryYson(
        GetNativeConnection(),
        fragment,
        udfRegistryPath,
        options,
        memoryChunkProvider,
        /*allowReverseScanForOrderBy*/ queryEngineConfig
            ? queryEngineConfig->AllowReverseScanForOrderBy.value_or(false)
            : false);
}

template <CTwoPhaseTableRequest TRequest>
void TClient::ExecuteTabletServiceRequest(
    const TYPath& path,
    TStringBuf action,
    TRequest request,
    const TMutatingOptions& options,
    const TExecuteTabletServiceRequestOptions& executeOptions)
{
    const auto& connection = GetNativeConnection();
    if (connection->GetConfig()->UseCypressProxyForTwoPhaseTableOperations &&
        connection->GetCypressProxyChannel())
    {
        auto proxy = CreateObjectServiceWriteProxy();
        auto rpcRequest = CreateTwoPhaseTableOperationRequest(proxy, path, std::move(request));
        SetMutationId(rpcRequest, options);
        WaitFor(rpcRequest->Invoke())
            .ThrowOnError();
    } else {
        auto client = MakeStrong(this);
        auto target = ResolveTwoPhaseTableOperationTarget(
            client,
            path,
            executeOptions.AllowSequoia,
            executeOptions.RequiredServerFeature);
        ExecuteTwoPhaseTableOperationViaMaster(client, target, action, &request);
    }
}

void TClient::DoMountTable(
    const TYPath& path,
    const TMountTableOptions& options)
{
    NTabletClient::NProto::TReqMount req;
    req.set_first_tablet_index(options.FirstTabletIndex.value_or(-1));
    req.set_last_tablet_index(options.LastTabletIndex.value_or(-1));
    if (options.CellId) {
        ToProto(req.mutable_cell_id(), options.CellId);
    }
    if (!options.TargetCellIds.empty()) {
        ToProto(req.mutable_target_cell_ids(), options.TargetCellIds);
    }
    req.set_freeze(options.Freeze);

    auto mountTimestamp = WaitFor(Connection_->GetTimestampProvider()->GenerateTimestamps())
        .ValueOrThrow();
    req.set_mount_timestamp(ToProto(mountTimestamp));

    ExecuteTabletServiceRequest(path, "Mounting", std::move(req), options);
}

void TClient::DoUnmountTable(
    const TYPath& path,
    const TUnmountTableOptions& options)
{
    NTabletClient::NProto::TReqUnmount req;
    req.set_first_tablet_index(options.FirstTabletIndex.value_or(-1));
    req.set_last_tablet_index(options.LastTabletIndex.value_or(-1));
    req.set_force(options.Force);

    ExecuteTabletServiceRequest(path, "Unmounting", std::move(req), options);
}

void TClient::DoRemountTable(
    const TYPath& path,
    const TRemountTableOptions& options)
{
    NTabletClient::NProto::TReqRemount req;
    req.set_first_tablet_index(options.FirstTabletIndex.value_or(-1));
    req.set_last_tablet_index(options.LastTabletIndex.value_or(-1));

    ExecuteTabletServiceRequest(path, "Remounting", std::move(req), options);
}

void TClient::DoFreezeTable(
    const TYPath& path,
    const TFreezeTableOptions& options)
{
    NTabletClient::NProto::TReqFreeze req;
    req.set_first_tablet_index(options.FirstTabletIndex.value_or(-1));
    req.set_last_tablet_index(options.LastTabletIndex.value_or(-1));

    ExecuteTabletServiceRequest(path, "Freezing", std::move(req), options);
}

void TClient::DoUnfreezeTable(
    const TYPath& path,
    const TUnfreezeTableOptions& options)
{
    NTabletClient::NProto::TReqUnfreeze req;
    req.set_first_tablet_index(options.FirstTabletIndex.value_or(-1));
    req.set_last_tablet_index(options.LastTabletIndex.value_or(-1));

    ExecuteTabletServiceRequest(path, "Unfreezing", std::move(req), options);
}

void TClient::DoCancelTabletTransition(
    NTabletClient::TTabletId tabletId,
    const TCancelTabletTransitionOptions& options)
{
    auto req = TTabletYPathProxy::CancelTabletTransition(FromObjectId(tabletId));
    SetMutationId(req, options);

    auto cellTag = CellTagFromId(tabletId);
    auto proxy = CreateObjectServiceWriteProxy(cellTag);

    WaitFor(proxy.Execute(req))
        .ThrowOnError();
}

NTabletClient::NProto::TReqReshard TClient::MakeReshardRequest(
    const TReshardTableOptions& options)
{
    NTabletClient::NProto::TReqReshard req;
    req.set_first_tablet_index(options.FirstTabletIndex.value_or(-1));
    req.set_last_tablet_index(options.LastTabletIndex.value_or(-1));
    ToProto(req.mutable_trimmed_row_counts(), options.TrimmedRowCounts);
    ToProto(req.mutable_cumulative_data_weights(), options.CumulativeDataWeights);

    return req;
}

std::vector<TLegacyOwningKey> TClient::PickUniformPivotKeys(
    const TYPath& path,
    int tabletCount)
{
    if (tabletCount > MaxTabletCount) {
        THROW_ERROR_EXCEPTION("Tablet count cannot exceed the limit of %v",
            MaxTabletCount);
    }

    auto proxy = CreateObjectServiceReadProxy(TMasterReadOptions());
    auto req = TTableYPathProxy::Get(path + "/@schema");
    auto rspOrError = WaitFor(proxy.Execute(req));
    THROW_ERROR_EXCEPTION_IF_FAILED(rspOrError, "Error fetching table schema");

    auto schema = ConvertTo<TTableSchemaPtr>(TYsonString(rspOrError.Value()->value()));

    if (schema->IsEmpty()) {
        THROW_ERROR_EXCEPTION("Table schema is empty");
    }

    const auto& column = schema->Columns()[0];
    if (column.SortOrder() != ESortOrder::Ascending) {
        THROW_ERROR_EXCEPTION("Table is not sorted");
    }
    if (!column.IsOfV1Type()) {
        THROW_ERROR_EXCEPTION("First key column type %Qv is too complex",
            *column.LogicalType());
    }
    if (!IsIntegralType(column.CastToV1Type())) {
        THROW_ERROR_EXCEPTION("First key column has improper type: expected integral, got %Qv",
            *column.LogicalType());
    }

    auto [lower, upper] = GetUniformReshardColumnBounds(column);
    i128 rangeSize = upper - lower + 1;
    bool isSigned = IsIntegralTypeSigned(column.CastToV1Type());
    tabletCount = static_cast<int>(std::min<i128>(tabletCount, rangeSize));

    TUnversionedOwningRowBuilder builder;
    std::vector<TLegacyOwningKey> pivots;
    pivots.push_back(builder.FinishRow());

    for (int tabletIndex = 1; tabletIndex < tabletCount; ++tabletIndex) {
        i128 value = lower + rangeSize * tabletIndex / tabletCount;
        if (isSigned) {
            builder.AddValue(MakeUnversionedInt64Value(static_cast<i64>(value)));
        } else {
            builder.AddValue(MakeUnversionedUint64Value(static_cast<ui64>(value)));
        }
        pivots.push_back(builder.FinishRow());
    }

    return pivots;
}

void TClient::DoReshardTableWithPivotKeys(
    const TYPath& path,
    const std::vector<TLegacyOwningKey>& pivotKeys,
    const TReshardTableOptions& options)
{
    auto req = MakeReshardRequest(options);
    ToProto(req.mutable_pivot_keys(), pivotKeys);
    req.set_tablet_count(pivotKeys.size());

    ExecuteTabletServiceRequest(path, "Resharding", std::move(req), options);
}

void TClient::DoReshardTableWithTabletCount(
    const TYPath& path,
    int tabletCount,
    const TReshardTableOptions& options)
{
    if (options.Uniform.value_or(false)) {
        if (options.FirstTabletIndex || options.LastTabletIndex) {
            THROW_ERROR_EXCEPTION("Tablet indices cannot be specified for uniform reshard");
        }

        auto pivots = PickUniformPivotKeys(path, tabletCount);
        DoReshardTableWithPivotKeys(path, pivots, options);
        return;
    }

    auto dynamicConfig = GetNativeConnection()->GetConfig();

    if (options.EnableSlicing.value_or(dynamicConfig->EnableReshardWithSlicingByDefault)) {
        try {
            auto pivots = PickPivotKeysWithSlicing(
                MakeStrong(this),
                path,
                tabletCount,
                options,
                Logger);
            DoReshardTableWithPivotKeys(path, pivots, options);
            return;
        } catch (const TErrorException& ex) {
            if (ex.Error().FindMatching(NChunkClient::EErrorCode::TooManyChunksToFetch)) {
                YT_TLOG_DEBUG("Too many chunks have been requested to fetch, fallback to reshard without slicing")
                    .With(ex);
            } else if (dynamicConfig->EnableReshardWithSlicingByDefault) {
                YT_TLOG_DEBUG("Failed to pick pivot keys with slicing, fallback to reshard without slicing")
                    .With(ex);
            } else {
                throw;
            }
        }
    }

    auto req = MakeReshardRequest(options);
    req.set_tablet_count(tabletCount);

    ExecuteTabletServiceRequest(path, "Resharding", std::move(req), options);
}

std::vector<TTabletActionId> TClient::DoReshardTableAutomatic(
    const TYPath& path,
    const TReshardTableAutomaticOptions& options)
{
    if (options.FirstTabletIndex || options.LastTabletIndex) {
        THROW_ERROR_EXCEPTION("Tablet indices cannot be specified for automatic reshard");
    }

    TTableId tableId;
    TCellTag externalCellTag;
    auto attributes =  NTableClient::ResolveExternalTable(
        MakeStrong(this),
        path,
        &tableId,
        &externalCellTag,
        {"tablet_cell_bundle", "dynamic"});

    if (TypeFromId(tableId) != EObjectType::Table) {
        THROW_ERROR_EXCEPTION("Invalid type of %v: expected %Qlv, got %Qlv",
            path,
            EObjectType::Table,
            TypeFromId(tableId));
    }

    if (!attributes->Get<bool>("dynamic")) {
        THROW_ERROR_EXCEPTION("Table %v must be dynamic",
            path);
    }

    auto bundle = attributes->Get<std::string>("tablet_cell_bundle");
    ValidatePermissionImpl("//sys/tablet_cell_bundles/" + ToYPathLiteral(bundle), EPermission::Use);

    auto req = TTableYPathProxy::ReshardAutomatic(FromObjectId(tableId));
    SetMutationId(req, options);
    req->set_keep_actions(options.KeepActions);
    auto proxy = CreateObjectServiceWriteProxy(externalCellTag);
    auto protoRsp = WaitFor(proxy.Execute(req))
        .ValueOrThrow();
    return FromProto<std::vector<TTabletActionId>>(protoRsp->tablet_actions());
}

void TClient::DoAlterTable(
    const TYPath& path,
    const TAlterTableOptions& options)
{
    auto config = GetNativeConnection()->GetConfig();
    if (options.Dynamic && config->UseTwoPhaseDynamicityAlter) {
        if (options.TransactionId) {
            THROW_ERROR_EXCEPTION("Cannot alter table dynamicity in transaction");
        }

        options.ValidateForTwoPhaseAlter();

        NTabletClient::NProto::TReqTwoPhaseAlter req;
        req.set_dynamic(*options.Dynamic);

        try {
            ExecuteTabletServiceRequest(
                path,
                "Altering",
                std::move(req),
                options,
                {
                    .AllowSequoia = false,
                    .RequiredServerFeature = EMasterFeature::AlterTable2PC,
                });
            return;
        } catch (const std::exception& ex) {
            auto error = TError(ex);
            if (!error.FindMatching(NRpc::EErrorCode::UnsupportedServerFeature)) {
                throw;
            }

            YT_TLOG_DEBUG("Required master feature is unsupported")
                .With("Feature", EMasterFeature::AlterTable2PC)
                .With("Action", "Altering")
                .With("Path", path)
                .With(error);
        }

        YT_TLOG_DEBUG("Falling back to legacy table alter")
            .With("Path", path);
    }

    auto req = TTableYPathProxy::Alter(path);
    SetTransactionId(req, options, true);
    SetMutationId(req, options);

    if (options.SchemaId) {
        ToProto(req->mutable_schema_id(), *options.SchemaId);
    }

    if (options.ConstrainedSchema) {
        if (options.Constraints) {
            ValidateConstraintsMatch(*options.ConstrainedSchema, *options.Constraints);
        }
        if (options.Schema) {
            if (options.ConstrainedSchema->TableSchema() != *options.Schema) {
                THROW_ERROR_EXCEPTION("Both \"schema\" and \"constrained_schema\" specified and the schemas do not match")
                    .With("schema", *options.Schema)
                    .With("constrained_schema", *options.ConstrainedSchema);
            }
        }

        ToProto(req->mutable_schema(), options.ConstrainedSchema->TableSchema());
        ToProto(req->mutable_constraints(), options.ConstrainedSchema->ColumnToConstraint());
    } else {
        if (options.Constraints) {
            ToProto(req->mutable_constraints(), *options.Constraints);
        }
        if (options.Schema) {
            ToProto(req->mutable_schema(), *options.Schema);
        }
    }

    if (options.Dynamic) {
        req->set_dynamic(*options.Dynamic);
    }
    if (options.UpstreamReplicaId) {
        ToProto(req->mutable_upstream_replica_id(), *options.UpstreamReplicaId);
    }
    if (options.SchemaModification) {
        req->set_schema_modification(ToProto(*options.SchemaModification));
    }
    if (options.ReplicationProgress) {
        ToProto(req->mutable_replication_progress(), *options.ReplicationProgress);
    }
    if (options.ClipTimestamp) {
        req->set_clip_timestamp(ToProto(*options.ClipTimestamp));
    }

    auto proxy = CreateObjectServiceWriteProxy();
    WaitFor(proxy.Execute(req))
        .ThrowOnError();
}

void TClient::DoTrimTable(
    const TYPath& path,
    int tabletIndex,
    i64 trimmedRowCount,
    const TTrimTableOptions& options)
{
    const auto& tableMountCache = Connection_->GetTableMountCache();
    auto tableInfo = WaitFor(tableMountCache->GetTableInfo(path))
        .ValueOrThrow();

    tableInfo->ValidateDynamic();
    tableInfo->ValidateOrdered();

    TTabletInfoPtr tabletInfo;
    try {
        tabletInfo = tableInfo->GetTabletByIndexOrThrow(tabletIndex);
        ValidateTabletMounted(tableInfo, tabletInfo);

        const auto& permissionCache = Connection_->GetPermissionCache();
        NSecurityClient::TPermissionKey permissionKey{
            .Path = FromObjectId(tableInfo->TableId),
            .User = Options_.GetAuthenticatedUser(),
            .Permission = NYTree::EPermission::Write,
        };
        WaitFor(permissionCache->Get(permissionKey))
            .ThrowOnError();

        auto channel = GetCellChannelOrThrow(tabletInfo->CellId);

        TTabletServiceProxy proxy(channel);
        proxy.SetDefaultTimeout(options.Timeout.value_or(Connection_->GetConfig()->DefaultTrimTableTimeout));

        auto req = proxy.Trim();
        ToProto(req->mutable_tablet_id(), tabletInfo->TabletId);
        req->set_mount_revision(ToProto(tabletInfo->MountRevision));
        req->set_trimmed_row_count(trimmedRowCount);

        WaitFor(req->Invoke())
            .ValueOrThrow();
    } catch (const std::exception& ex) {
        auto error = TError(ex);
        if (tabletInfo) {
            tableMountCache->InvalidateOnError(
                error,
                /*forceRetry*/ true,
                /*tabletIdHint*/ tabletInfo->TabletId);
        } else if (error.FindMatching(NTabletClient::EErrorCode::NoSuchTablet)) {
            // A reshard may have added tablets absent from the cached table info.
            tableMountCache->InvalidateTable(tableInfo);
        }
        throw;
    }
}

void TClient::DoAlterTableReplica(
    TTableReplicaId replicaId,
    const TAlterTableReplicaOptions& options)
{
    for (const auto& handler : TypeHandlers_) {
        if (auto result = handler->AlterTableReplica(replicaId, options)) {
            return;
        }
    }

    THROW_ERROR_EXCEPTION("Unsupported object type %Qlv", TypeFromId(replicaId));
}

TYsonString TClient::DoGetTablePivotKeys(
    const TYPath& path,
    const TGetTablePivotKeysOptions& options)
{
    const auto& tableMountCache = Connection_->GetTableMountCache();
    auto tableInfo = WaitFor(tableMountCache->GetTableInfo(path))
        .ValueOrThrow();

    tableInfo->ValidateDynamic();
    tableInfo->ValidateSorted();

    auto keySchema = tableInfo->Schemas[ETableSchemaKind::Primary]->ToKeys();

    auto serializePivotKey = [&] (TFluentList fluent, const TTabletInfoPtr& tablet) {
        const auto& key = tablet->PivotKey;
        if (options.RepresentKeyAsList) {
            fluent
                .Item().DoListFor(key, [&] (TFluentList fluent, const TUnversionedValue& value) {
                    fluent
                        .Item().Value(value);
                });
        } else {
            fluent
                .Item().DoMapFor(key, [&] (TFluentMap fluent, const TUnversionedValue& value) {
                    YT_VERIFY(value.Id < keySchema->GetColumnCount());
                    fluent
                        .Item(keySchema->Columns()[value.Id].Name()).Value(value);
                });
        }
    };

    return BuildYsonStringFluently()
        .DoListFor(tableInfo->Tablets, serializePivotKey);
}

void TClient::DoCreateTableBackup(
    const TBackupManifestPtr& manifest,
    const TCreateTableBackupOptions& options)
{
    TBackupSession session(manifest, MakeStrong(this), options, Logger);
    session.RunCreate();
}

void TClient::DoRestoreTableBackup(
    const TBackupManifestPtr& manifest,
    const TRestoreTableBackupOptions& options)
{
    TBackupSession session(manifest, MakeStrong(this), options, Logger);
    session.RunRestore();
}

std::vector<TTabletActionId> TClient::DoBalanceTabletCells(
    const std::string& tabletCellBundle,
    const std::vector<TYPath>& movableTables,
    const TBalanceTabletCellsOptions& options)
{
    ValidatePermissionImpl("//sys/tablet_cell_bundles/" + ToYPathLiteral(tabletCellBundle), EPermission::Use);

    std::vector<TFuture<TTabletCellBundleYPathProxy::TRspBalanceTabletCellsPtr>> cellResponses;

    if (movableTables.empty()) {
        auto cellTags = Connection_->GetSecondaryMasterCellTags();
        cellTags.push_back(Connection_->GetPrimaryMasterCellTag());
        auto path = Format("//sys/tablet_cell_bundles/%v", ToYPathLiteral(tabletCellBundle));
        auto req = TTabletCellBundleYPathProxy::BalanceTabletCells(path);
        SetMutationId(req, options);
        req->set_keep_actions(options.KeepActions);
        for (const auto& cellTag : cellTags) {
            auto proxy = CreateObjectServiceWriteProxy(cellTag);
            cellResponses.push_back(proxy.Execute(req));
        }
    } else {
        THashMap<TCellTag, std::vector<TTableId>> tablesByCells;

        for (const auto& path : movableTables) {
            TTableId tableId;
            TCellTag externalCellTag;
            auto attributes =  NTableClient::ResolveExternalTable(
                MakeStrong(this),
                path,
                &tableId,
                &externalCellTag,
                {"dynamic", "tablet_cell_bundle"});

            if (TypeFromId(tableId) != EObjectType::Table) {
                THROW_ERROR_EXCEPTION(
                    "Invalid type of %v: expected %Qlv, got %Qlv",
                    path,
                    EObjectType::Table,
                    TypeFromId(tableId));
            }

            if (!attributes->Get<bool>("dynamic")) {
                THROW_ERROR_EXCEPTION("Table %v must be dynamic", path);
            }

            auto actualBundle = attributes->Find<std::string>("tablet_cell_bundle");
            if (!actualBundle || *actualBundle != tabletCellBundle) {
                THROW_ERROR_EXCEPTION("All tables must be from the tablet cell bundle %Qv", tabletCellBundle);
            }

            tablesByCells[externalCellTag].push_back(tableId);
        }

        for (const auto& [cellTag, tableIds] : tablesByCells) {
            auto req = TTabletCellBundleYPathProxy::BalanceTabletCells("//sys/tablet_cell_bundles/" + tabletCellBundle);
            req->set_keep_actions(options.KeepActions);
            SetMutationId(req, options);
            ToProto(req->mutable_movable_tables(), tableIds);
            auto proxy = CreateObjectServiceWriteProxy(cellTag);
            cellResponses.push_back(proxy.Execute(req));
        }
    }

    std::vector<TTabletActionId> tabletActions;
    for (auto& future : cellResponses) {
        auto errorOrRsp = WaitFor(future);
        if (errorOrRsp.IsOK()) {
            const auto& rsp = errorOrRsp.Value();
            auto tabletActionsFromCell = FromProto<std::vector<TTabletActionId>>(rsp->tablet_actions());
            tabletActions.insert(tabletActions.end(), tabletActionsFromCell.begin(), tabletActionsFromCell.end());
        } else {
            YT_TLOG_DEBUG("Tablet cell balancing subrequest failed")
                .With(errorOrRsp);
        }
    }

    return tabletActions;
}

void TClient::DoTransferBundleResources(
    const std::string& srcBundle,
    const std::string& dstBundle,
    NYTree::INodePtr resourceDelta,
    const TTransferBundleResourcesOptions& options)
{
    auto proxy = CreateObjectServiceWriteProxy();
    auto batchReq = proxy.ExecuteBatch();

    auto req = TTabletCellBundleYPathProxy::TransferBundleResources(GetTabletCellBundlePath(dstBundle));
    req->set_src_bundle(srcBundle);
    req->set_resource_delta(ToProto(ConvertToYsonString(resourceDelta)));
    SetMutationId(req, options);

    batchReq->AddRequest(req);

    auto batchRsp = WaitFor(batchReq->Invoke())
        .ValueOrThrow();
    batchRsp->GetResponse<TTabletCellBundleYPathProxy::TRspTransferBundleResources>(0)
        .ThrowOnError();
}

TPullQueueResult TClient::DoPullQueueImpl(
    const NYPath::TRichYPath& queuePath,
    i64 offset,
    int partitionIndex,
    const TQueueRowBatchReadOptions& rowBatchReadOptions,
    const TPullQueueOptions& options,
    bool checkPermissions)
{
    return CallAndRetryIfMetadataCacheIsInconsistent(
        GetNativeConnection(),
        options.DetailedProfilingInfo,
        Logger,
        [&] {
            return DoPullQueueImplOnce(
                queuePath,
                offset,
                partitionIndex,
                rowBatchReadOptions,
                options,
                checkPermissions);
        });
}

TPullQueueResult TClient::DoPullQueueImplOnce(
    const NYPath::TRichYPath& queuePath,
    i64 offset,
    int partitionIndex,
    const TQueueRowBatchReadOptions& rowBatchReadOptions,
    const TPullQueueOptions& options,
    bool checkPermissions)
{
    // Bypassing authentication is only possible when using the native tablet node api.
    YT_VERIFY(checkPermissions || options.UseNativeTabletNodeApi);

    THROW_ERROR_EXCEPTION_IF(
        offset < 0,
        "Cannot read table %v at a negative offset %v",
        queuePath,
        offset);

    NProfiling::TWallTimer timer;
    const auto& tableMountCache = Connection_->GetTableMountCache();
    auto tableInfo = WaitFor(tableMountCache->GetTableInfo(queuePath.GetPath()))
        .ValueOrThrow();
    auto mountCacheWaitTime = timer.GetElapsedTime();

    tableInfo->ValidateDynamic();
    tableInfo->ValidateOrdered();

    // The non-native API via SelectRows checks permissions on its own.
    std::optional<TDuration> permissionCacheWaitTime;
    if (checkPermissions && options.UseNativeTabletNodeApi) {
        timer.Restart();
        CheckReadPermission(queuePath.GetPath(), tableInfo, Options_, Connection_);
        permissionCacheWaitTime = timer.GetElapsedTime();
    }

    if (options.DetailedProfilingInfo && tableInfo->EnableDetailedProfiling) {
        options.DetailedProfilingInfo->EnableDetailedTableProfiling = true;
        if (!options.DetailedProfilingInfo->TablePath) {
            // NB: Could be already set to consumer path.
            options.DetailedProfilingInfo->TablePath = queuePath.GetPath();
        }
        options.DetailedProfilingInfo->MountCacheWaitTime += mountCacheWaitTime;
        if (permissionCacheWaitTime) {
            options.DetailedProfilingInfo->PermissionCacheWaitTime += *permissionCacheWaitTime;
        }
    }

    // The code below is used to facilitate reading from [chaos] replicated tables and
    // performing sync reads from async chaos replicas.

    const auto& schema = tableInfo->Schemas[ETableSchemaKind::Primary];

    if (options.FallbackReplicaId && tableInfo->UpstreamReplicaId != options.FallbackReplicaId) {
        THROW_ERROR_EXCEPTION("Invalid upstream replica id for chosen sync replica %Qv: expected %v, got %v",
            queuePath,
            options.FallbackReplicaId,
            tableInfo->UpstreamReplicaId);
    }

    if (options.FallbackTableSchema && tableInfo->ReplicationCardId) {
        ValidateTableSchemaUpdateInternal(
            *options.FallbackTableSchema,
            *tableInfo->Schemas[ETableSchemaKind::Primary],
            SchemaUpdateEnabledFeatures,
            /*isTableDynamic*/ true,
            /*isTableEmpty*/ false,
            /*allowAlterKeyColumnToAny*/ false,
            /*allowResetMaxInlineHunkSize*/ true);
    }

    // The non-native API via SelectRows redirects requests to fallback-replicas on its own.
    if ((tableInfo->IsReplicated() ||
        tableInfo->IsChaosReplicated() ||
        (tableInfo->ReplicationCardId && options.ReplicaConsistency == EReplicaConsistency::Sync)) &&
        options.UseNativeTabletNodeApi)
    {
        auto isChaos = static_cast<bool>(tableInfo->ReplicationCardId);

        auto bannedReplicaTracker = isChaos || tableInfo->IsChaosReplicated()
            ? Connection_->GetBannedReplicaTrackerCache()->GetTracker(tableInfo->TableId)
            : nullptr;

        auto pickedSyncReplicas = isChaos
            ? PickInSyncChaosReplicas(Connection_, tableInfo, options)
            : WaitFor(PickInSyncReplicas(Connection_, tableInfo, options))
                .ValueOrThrow();

        auto connectionConfig = Connection_->GetConfig();
        auto retryCountLimit = isChaos
            ? connectionConfig->ReplicaFallbackRetryCount
            : 0;

        TErrorOr<TPullQueueResult> resultOrError;

        THashMap<TReplicaId, TError> triedReplicaIds;
        for (int retryCount = 0; retryCount <= retryCountLimit; ++retryCount) {
            TTableReplicaInfoPtrList inSyncReplicas;
            std::vector<TTableReplicaId> bannedSyncReplicaIds;
            for (const auto& replicaInfo : pickedSyncReplicas) {
                if (bannedReplicaTracker && bannedReplicaTracker->IsReplicaBanned(replicaInfo->ReplicaId)) {
                    bannedSyncReplicaIds.push_back(replicaInfo->ReplicaId);
                } else if (connectionConfig->BannedInSyncReplicaClusters.contains(replicaInfo->ClusterName)) {
                    bannedSyncReplicaIds.push_back(replicaInfo->ReplicaId);
                } else if (triedReplicaIds.contains(replicaInfo->ReplicaId)) {
                    continue;
                } else {
                    inSyncReplicas.push_back(replicaInfo);
                }
            }

            if (inSyncReplicas.empty()) {
                std::vector<TError> replicaErrors;
                if (bannedReplicaTracker) {
                    for (auto bannedReplicaId : bannedSyncReplicaIds) {
                        if (auto error = bannedReplicaTracker->GetReplicaError(bannedReplicaId); !error.IsOK()) {
                            replicaErrors.push_back(std::move(error));
                        }
                    }

                    for (const auto& [_, error] : triedReplicaIds) {
                        replicaErrors.push_back(error);
                    }
                }

                auto error = TError(
                    NTabletClient::EErrorCode::NoInSyncReplicas,
                    "No working in-sync replicas found for table %v",
                    tableInfo->Path)
                    .With("banned_replicas", bannedSyncReplicaIds);
                *error.MutableInnerErrors() = std::move(replicaErrors);
                THROW_ERROR error;
            }

            auto replicaFallbackInfo = GetReplicaFallbackInfo(inSyncReplicas);
            replicaFallbackInfo.OriginalTableSchema = schema;

            auto unresolveOptions = options;
            unresolveOptions.ReplicaConsistency = EReplicaConsistency::None;
            unresolveOptions.FallbackTableSchema = replicaFallbackInfo.OriginalTableSchema;
            unresolveOptions.FallbackReplicaId = replicaFallbackInfo.ReplicaId;
            resultOrError = WaitFor(DynamicPointerCast<IInternalClient>(replicaFallbackInfo.Client)->PullQueueUnauthenticated(
                replicaFallbackInfo.Path,
                offset,
                partitionIndex,
                rowBatchReadOptions,
                unresolveOptions));
            if (resultOrError.IsOK()) {
                return resultOrError.Value();
            }

            YT_TLOG_DEBUG("Fallback to replica failed")
                .With("ReplicaId", replicaFallbackInfo.ReplicaId)
                .With(resultOrError);

            if (bannedReplicaTracker) {
                if (auto banReplicaDirective = TReplicaBanDirective::FromError(resultOrError);
                    banReplicaDirective.Mode == EBanMode::Replica &&
                    banReplicaDirective.ReplicaId == replicaFallbackInfo.ReplicaId)
                {
                    bannedReplicaTracker->BanReplica(replicaFallbackInfo.ReplicaId, resultOrError.Truncate());
                } else {
                    // Do not ban but exclude from current invocation.
                    EmplaceOrCrash(triedReplicaIds, replicaFallbackInfo.ReplicaId, resultOrError.Truncate());
                }
            }
        }

        YT_VERIFY(!resultOrError.IsOK());
        resultOrError.ThrowOnError();
    } else if (tableInfo->IsReplicationLog()) {
        THROW_ERROR_EXCEPTION("This query is not supported for replication log tables");
    }

    // The code below performs the actual request.
    auto adjustedRowBatchReadOptions = rowBatchReadOptions;
    adjustedRowBatchReadOptions.MaxRowCount = ComputeRowsToRead(rowBatchReadOptions);

    TPullQueueRowsetResult result;
    if (options.UseNativeTabletNodeApi) {
        result = DoPullQueueViaTabletNodeApi(
            queuePath,
            offset,
            partitionIndex,
            adjustedRowBatchReadOptions,
            options,
            checkPermissions);
    } else {
        result = DoPullQueueViaSelectRows(
            queuePath,
            offset,
            partitionIndex,
            adjustedRowBatchReadOptions,
            options);
    }

    auto startOffset = offset;
    if (!result.Rowset->GetRows().Empty()) {
        startOffset = GetStartOffset(result.Rowset);
    }

    return TPullQueueResult{
        .Rowset = CreateQueueRowset(std::move(result.Rowset), startOffset),
        .ResponseSizeLimitReached = result.ResponseSizeLimitReached,
    };
}

TPullQueueResult TClient::DoPullQueue(
    const NYPath::TRichYPath& queuePath,
    i64 offset,
    int partitionIndex,
    const TQueueRowBatchReadOptions& rowBatchReadOptions,
    const TPullQueueOptions& options)
{
    return DoPullQueueImpl(
        queuePath,
        offset,
        partitionIndex,
        rowBatchReadOptions,
        options,
        /*checkPermissions*/ true);
}

TPullQueueResult TClient::DoPullQueueUnauthenticated(
    const NYPath::TRichYPath& queuePath,
    i64 offset,
    int partitionIndex,
    const TQueueRowBatchReadOptions& rowBatchReadOptions,
    const TPullQueueOptions& options)
{
    return DoPullQueueImpl(
        queuePath,
        offset,
        partitionIndex,
        rowBatchReadOptions,
        options,
        /*checkPermissions*/ false);
}

TClient::TPullQueueRowsetResult TClient::DoPullQueueViaSelectRows(
    const NYPath::TRichYPath& queuePath,
    i64 offset,
    int partitionIndex,
    const TQueueRowBatchReadOptions& rowBatchReadOptions,
    const TPullQueueOptions& options)
{
    auto rowsToRead = rowBatchReadOptions.MaxRowCount;

    auto readResult = DoSelectRows(
        Format(
            "* from [%v] where [$tablet_index] = %v and [$row_index] between %v and %v",
            queuePath.GetPath(),
            partitionIndex,
            offset,
            offset + rowsToRead - 1),
        options);

    if (readResult.Rowset->GetRows().Empty()) {
        readResult = DoSelectRows(
            Format(
                "* from [%v] where [$tablet_index] = %v and [$row_index] >= %v limit %v",
                queuePath.GetPath(),
                partitionIndex,
                offset,
                rowsToRead),
            options);
    }

    return TPullQueueRowsetResult{
        .Rowset = std::move(readResult.Rowset),
    };
}

TClient::TPullQueueRowsetResult TClient::DoPullQueueViaTabletNodeApi(
    const NYPath::TRichYPath& queuePath,
    i64 offset,
    int partitionIndex,
    const TQueueRowBatchReadOptions& rowBatchReadOptions,
    const TPullQueueOptions& options,
    bool checkPermissions)
{
    const auto& tableMountCache = Connection_->GetTableMountCache();
    auto tableInfo = WaitFor(tableMountCache->GetTableInfo(queuePath.GetPath()))
        .ValueOrThrow();

    tableInfo->ValidateDynamic();
    tableInfo->ValidateOrdered();

    if (checkPermissions) {
        CheckReadPermission(queuePath.GetPath(), tableInfo, Options_, Connection_);
    }

    auto tabletInfo = tableInfo->GetTabletByIndexOrThrow(partitionIndex);

    ValidateTabletMountedOrFrozen(tableInfo, tabletInfo);
    auto channel = GetReadCellChannelOrThrow(tabletInfo->CellId);
    TQueryServiceProxy proxy(channel);

    auto req = proxy.FetchTableRows();
    ToProto(req->mutable_tablet_id(), tabletInfo->TabletId);
    ToProto(req->mutable_cell_id(), tabletInfo->CellId);
    req->set_mount_revision(ToProto(tabletInfo->MountRevision));
    req->set_tablet_index(partitionIndex);
    req->set_row_index(offset);
    req->set_max_row_count(rowBatchReadOptions.MaxRowCount);
    req->set_max_data_weight(rowBatchReadOptions.MaxDataWeight);
    ToProto(req->mutable_options()->mutable_workload_descriptor(), options.WorkloadDescriptor);

    const auto& connectionConfig = Connection_->GetConfig();
    req->SetTimeout(options.Timeout.value_or(connectionConfig->DefaultFetchTableRowsTimeout));
    if (connectionConfig->PullQueueResponseCodec.has_value()) {
        req->SetResponseCodec(connectionConfig->PullQueueResponseCodec.value());
    }

    auto rsp = WaitFor(req->Invoke())
        .ValueOrThrow();

    struct TPullQueueTag {};
    auto responseData = MergeRefsToRef<TPullQueueTag>(rsp->Attachments());
    auto reader = CreateWireProtocolReader(responseData, New<TRowBuffer>(TPullQueueTag{}));
    std::vector<TUnversionedRow> rows;
    while (!reader->IsFinished()) {
        auto batch = reader->ReadUnversionedRowset(/*captureValues*/ true);
        rows.reserve(rows.size() + batch.size());
        rows.insert(rows.end(), batch.begin(), batch.end());
    }

    return TPullQueueRowsetResult{
        .Rowset = CreateRowset(
            tableInfo->Schemas[ETableSchemaKind::Query],
            MakeSharedRange(rows, reader->GetRowBuffer())),
        .ResponseSizeLimitReached = YT_OPTIONAL_FROM_PROTO(*rsp, response_size_limit_reached),
    };
}

TPullQueueResult TClient::DoPullQueueConsumer(
    const NYPath::TRichYPath& consumerPath,
    const NYPath::TRichYPath& queuePath,
    std::optional<i64> offset,
    int partitionIndex,
    const TQueueRowBatchReadOptions& rowBatchReadOptions,
    const TPullQueueConsumerOptions& options)
{
    NProfiling::TWallTimer timer;
    const auto& tableMountCache = Connection_->GetTableMountCache();
    auto tableInfo = WaitFor(tableMountCache->GetTableInfo(consumerPath.GetPath()))
        .ValueOrThrow();
    auto mountCacheWaitTime = timer.GetElapsedTime();

    timer.Restart();
    CheckReadPermission(consumerPath.GetPath(), tableInfo, Options_, Connection_);
    auto permissionCacheWaitTime = timer.GetElapsedTime();

    if (options.DetailedProfilingInfo && tableInfo->EnableDetailedProfiling) {
        options.DetailedProfilingInfo->EnableDetailedTableProfiling = true;
        options.DetailedProfilingInfo->TablePath = consumerPath.GetPath();
        options.DetailedProfilingInfo->MountCacheWaitTime += mountCacheWaitTime;
        options.DetailedProfilingInfo->PermissionCacheWaitTime += permissionCacheWaitTime;
    }

    auto registrationCheckResult = Connection_->GetQueueConsumerRegistrationManagerOrThrow()->GetRegistrationOrThrow(queuePath, consumerPath);

    IClientPtr queueClusterClient = MakeStrong(this);
    if (auto queueCluster = queuePath.GetCluster()) {
        auto queueClusterConnection = FindRemoteConnection(Connection_, *queueCluster);
        if (!queueClusterConnection) {
            THROW_ERROR_EXCEPTION(
                "Queue cluster %Qv was not found for path %v",
                *queueCluster,
                queuePath);
        }

        auto queueClientOptions = NNative::TClientOptions::FromUser(Options_.GetAuthenticatedUser());

        queueClusterClient = queueClusterConnection->CreateNativeClient(queueClientOptions);
        YT_VERIFY(queueClusterClient);
    }

    i64 resultOffset = 0;
    if (offset) {
        resultOffset = *offset;
    } else {
        // PullQueueConsumer is supported only for consumers from current cluster.
        IClientPtr consumerClusterClient = MakeStrong(this);

        auto subConsumerClient = CreateSubConsumerClient(consumerClusterClient, queueClusterClient, consumerPath, queuePath);
        auto partitions = WaitFor(subConsumerClient->CollectPartitions(std::vector<int>{partitionIndex}))
            .ValueOrThrow();
        if (partitions.size() < 1) {
            YT_TLOG_DEBUG("Consumer partition was not found during offset calculation")
                .With("PartitionIndex", partitionIndex)
                .With("ConsumerPath", consumerPath)
                .With("QueuePath", queuePath);

            THROW_ERROR_EXCEPTION(
                "Failed to calculate current offset for consumer %v for queue %v",
                consumerPath,
                queuePath);
        }
        resultOffset = partitions[0].NextRowIndex;
    }

    TPullQueueOptions pullQueueOptions = options;
    pullQueueOptions.UseNativeTabletNodeApi = true;

    return WaitFor(DynamicPointerCast<IInternalClient>(queueClusterClient)->PullQueueUnauthenticated(
        queuePath,
        resultOffset,
        partitionIndex,
        rowBatchReadOptions,
        pullQueueOptions))
        .ValueOrThrow();
}

void TClient::DoRegisterQueueConsumer(
    const NYPath::TRichYPath& queuePath,
    const NYPath::TRichYPath& consumerPath,
    bool vital,
    const TRegisterQueueConsumerOptions& options)
{
    auto queueConnection = FindRemoteConnection(Connection_, queuePath.GetCluster());
    const auto& queueTableMountCache = queueConnection->GetTableMountCache();
    auto queueTableInfo = WaitFor(queueTableMountCache->GetTableInfo(queuePath.GetPath()))
        .ValueOrThrow();

    NSecurityClient::TPermissionKey permissionKey{
        .Path = FromObjectId(queueTableInfo->TableId),
        .User = Options_.GetAuthenticatedUser(),
        .Permission = EPermission::RegisterQueueConsumer,
        .Vital = vital,
    };
    const auto& permissionCache = queueConnection->GetPermissionCache();
    WaitFor(permissionCache->Get(permissionKey))
        .ThrowOnError();

    auto registrationCache = Connection_->GetQueueConsumerRegistrationManagerOrThrow();
    registrationCache->RegisterQueueConsumer(queuePath, consumerPath, vital, options.Partitions);

    YT_TLOG_DEBUG("Registered queue consumer")
        .With("Queue", queuePath)
        .With("Consumer", consumerPath)
        .With("Vital", vital)
        .With("Partitions", options.Partitions);
}

void TClient::DoUnregisterQueueConsumer(
    const NYPath::TRichYPath& queuePath,
    const NYPath::TRichYPath& consumerPath,
    const TUnregisterQueueConsumerOptions& /*options*/)
{
    auto queueConnection = FindRemoteConnection(Connection_, queuePath.GetCluster());
    const auto& tableMountCache = queueConnection->GetTableMountCache();
    auto queueTableInfoOrError = WaitFor(tableMountCache->GetTableInfo(queuePath.GetPath()));

    auto consumerConnection = FindRemoteConnection(Connection_, consumerPath.GetCluster());
    auto consumerTableInfoOrError = WaitFor(consumerConnection->GetTableMountCache()->GetTableInfo(consumerPath.GetPath()));

    // NB: We cannot really check permissions if the objects are not available anymore.
    // For now, we will allow anyone to delete registrations with nonexistent queues/consumers.
    if (queueTableInfoOrError.IsOK() && consumerTableInfoOrError.IsOK()) {
        const auto& queueTableInfo = queueTableInfoOrError.Value();
        const auto& consumerTableInfo = consumerTableInfoOrError.Value();

        NSecurityClient::TPermissionKey queuePermissionKey{
            .Path = FromObjectId(queueTableInfo->TableId),
            .User = Options_.GetAuthenticatedUser(),
            .Permission = EPermission::Remove,
        };

        NSecurityClient::TPermissionKey consumerPermissionKey{
            .Path = FromObjectId(consumerTableInfo->TableId),
            .User = Options_.GetAuthenticatedUser(),
            .Permission = EPermission::Remove,
        };

        WaitFor(AnySucceeded(std::vector{
            queueConnection->GetPermissionCache()->Get(queuePermissionKey),
            consumerConnection->GetPermissionCache()->Get(consumerPermissionKey)
        }))
            .ThrowOnError();
    }

    auto registrationCache = Connection_->GetQueueConsumerRegistrationManagerOrThrow();
    registrationCache->UnregisterQueueConsumer(queuePath, consumerPath);

    YT_TLOG_DEBUG("Unregistered queue consumer")
        .With("Queue", queuePath)
        .With("Consumer", consumerPath);
}

std::vector<TListQueueConsumerRegistrationsResult> TClient::DoListQueueConsumerRegistrations(
    const std::optional<TRichYPath>& queuePath,
    const std::optional<TRichYPath>& consumerPath,
    const TListQueueConsumerRegistrationsOptions& /*options*/)
{
    auto registrationCache = Connection_->GetQueueConsumerRegistrationManagerOrThrow();
    auto registrations = registrationCache->ListRegistrations(queuePath, consumerPath);

    std::vector<TListQueueConsumerRegistrationsResult> result;
    result.reserve(registrations.size());
    for (const auto& registration : registrations) {
        result.push_back({
            .QueuePath = TRichYPath(registration.Queue),
            .ConsumerPath = TRichYPath(registration.Consumer),
            .Vital = registration.Vital,
            .Partitions = registration.Partitions,
        });
    }

    return result;
}

TCreateQueueProducerSessionResult TClient::DoCreateQueueProducerSession(
    const NYPath::TRichYPath& producerPath,
    const NYPath::TRichYPath& queuePath,
    const TQueueProducerSessionId& sessionId,
    const TCreateQueueProducerSessionOptions& options)
{
    // NB(apachee): Current implementation does not handle RT/CRT correctly and ignores
    // cluster in paths completely.

    // XXX(apachee): Maybe everything should be moved in queue_client.

    const auto& tableMountCache = GetTableMountCache();
    auto producerTableInfo = WaitFor(tableMountCache->GetTableInfo(producerPath.GetPath()))
        .ValueOrThrow();
    CheckWritePermission(producerPath.GetPath(), producerTableInfo, Options_, Connection_);

    auto queueCluster = Connection_->GetClusterName();
    if (!queueCluster) {
        THROW_ERROR_EXCEPTION("Cannot serve request, "
            "cluster connection was not properly configured with a cluster name");
    }

    auto transaction = WaitFor(StartTransaction(NTransactionClient::ETransactionType::Tablet, TTransactionStartOptions{}))
        .ValueOrThrow();

    auto nameTable = NQueueClient::NRecords::TQueueProducerSessionDescriptor::Get()->GetNameTable();

    NQueueClient::NRecords::TQueueProducerSessionKey sessionKey{
        .QueueCluster = *queueCluster,
        .QueuePath = queuePath.GetPath(),
        .SessionId = sessionId,
    };

    auto keys = FromRecordKeys(TRange(std::array{sessionKey}));

    auto sessionRowset = WaitFor(transaction->LookupRows(
        producerPath.GetPath(),
        nameTable,
        keys))
        .ValueOrThrow()
        .Rowset;

    TQueueProducerSequenceNumber lastSequenceNumber{-1};
    TQueueProducerEpoch epoch{0};
    auto responseUserMeta = options.UserMeta;

    auto mutationId = options.GetOrGenerateMutationId();

    auto records = ToRecords<NQueueClient::NRecords::TQueueProducerSession>(sessionRowset);
    // If rows is empty, then create new session.
    if (!records.empty()) {
        const auto& record = records[0];

        std::optional<NRpc::TMutationId> previousMutationId = record.SystemMeta
            ? record.SystemMeta->MutationId
            : std::nullopt;

        YT_TLOG_DEBUG("Fetched previous queue producer session info")
            .With("SequenceNumber", record.SequenceNumber)
            .With("Epoch", record.Epoch)
            .With("MutationId", previousMutationId);

        lastSequenceNumber = TQueueProducerSequenceNumber(record.SequenceNumber);

        epoch = !previousMutationId || *previousMutationId != mutationId
            ? TQueueProducerEpoch(record.Epoch.Underlying() + 1)
            : record.Epoch;

        if (!responseUserMeta && record.UserMeta) {
            responseUserMeta = ConvertTo<INodePtr>(*record.UserMeta);
        }
    } else {
        YT_TLOG_DEBUG("No info was available for this queue producer session, initializing");
    }

    TQueueProducerSystemMeta resultSystemMeta;
    resultSystemMeta.MutationId = mutationId;

    NQueueClient::NRecords::TQueueProducerSessionPartial resultRecord{
        .Key = sessionKey,
        .SequenceNumber = lastSequenceNumber,
        .Epoch = epoch,
        .SystemMeta = std::move(resultSystemMeta),
    };
    if (options.UserMeta) {
        resultRecord.UserMeta = ConvertToYsonString(options.UserMeta);
    }

    auto resultRows = FromRecords(TRange(std::array{resultRecord}));

    transaction->WriteRows(producerPath.GetPath(), nameTable, resultRows);
    WaitFor(transaction->Commit())
        .ValueOrThrow();

    YT_TLOG_DEBUG("Created queue producer session")
        .With("SequenceNumber", lastSequenceNumber)
        .With("Epoch", epoch);

    return TCreateQueueProducerSessionResult{
        .SequenceNumber = lastSequenceNumber,
        .Epoch = epoch,
        .UserMeta = std::move(responseUserMeta),
    };
}

void TClient::DoRemoveQueueProducerSession(
    const NYPath::TRichYPath& producerPath,
    const NYPath::TRichYPath& queuePath,
    const TQueueProducerSessionId& sessionId,
    const TRemoveQueueProducerSessionOptions& /*options*/)
{
    // NB(apachee): Current implementation does not handle RT/CRT correctly and ignores
    // cluster in paths completely.

    // XXX(apachee): Maybe everything should be moved in queue_client.

    const auto& tableMountCache = GetTableMountCache();
    auto producerTableInfo = WaitFor(tableMountCache->GetTableInfo(producerPath.GetPath()))
        .ValueOrThrow();
    CheckWritePermission(producerPath.GetPath(), producerTableInfo, Options_, Connection_);

    IClientPtr client = MakeStrong(this);

    auto queueCluster = Connection_->GetClusterName();
    if (!queueCluster) {
        THROW_ERROR_EXCEPTION("Cannot serve request, "
            "cluster connection was not properly configured with a cluster name");
    }

    auto transaction = WaitFor(client->StartTransaction(NTransactionClient::ETransactionType::Tablet))
        .ValueOrThrow();

    auto nameTable = NQueueClient::NRecords::TQueueProducerSessionDescriptor::Get()->GetNameTable();

    NQueueClient::NRecords::TQueueProducerSessionKey sessionKey{
        .QueueCluster = *queueCluster,
        .QueuePath = queuePath.GetPath(),
        .SessionId = sessionId,
    };

    auto keys = FromRecordKeys(TRange(std::array{sessionKey}));

    transaction->DeleteRows(producerPath.GetPath(), nameTable, keys);

    WaitFor(transaction->Commit())
        .ValueOrThrow();
}

TSyncAlienCellsResult TClient::DoSyncAlienCells(
    const std::vector<TAlienCellDescriptorLite>& alienCellDescriptors,
    const TSyncAlienCellOptions& options)
{
    auto channel = GetMasterChannelOrThrow(options.ReadFrom, PrimaryMasterCellTagSentinel);
    auto proxy = TChaosMasterServiceProxy(channel);
    proxy.SetDefaultTimeout(options.Timeout.value_or(Connection_->GetConfig()->DefaultSyncAlienCellsTimeout));
    auto req = proxy.SyncAlienCells();

    ToProto(req->mutable_cell_descriptors(), alienCellDescriptors);
    req->set_full_sync(options.FullSync);

    auto rsp = WaitFor(req->Invoke())
        .ValueOrThrow();

    return {
        FromProto<std::vector<TAlienCellDescriptor>>(rsp->cell_descriptors()),
        rsp->enable_metadata_cells()
    };
}

namespace {

////////////////////////////////////////////////////////////////////////////////

class TTabletPullRowsSession
    : public TRefCounted
{
public:
    struct TTabletRequest
    {
        int TabletIndex;
        std::optional<i64> StartReplicationRowIndex;
        TReplicationProgress Progress;
    };

    TTabletPullRowsSession(
        IClientPtr client,
        TTableSchemaPtr schema,
        int timestampColumnIndex,
        TTabletInfoPtr tabletInfo,
        bool versioned,
        const TPullRowsOptions& options,
        TTabletRequest request,
        IInvokerPtr invoker,
        i64 maxDataWeight,
        IMemoryUsageTrackerPtr memoryTracker,
        NLogging::TLogger logger)
        : Client_(std::move(client))
        , Schema_(std::move(schema))
        , TimestampColumnIndex_(timestampColumnIndex)
        , TabletInfo_(std::move(tabletInfo))
        , Versioned_(versioned)
        , Options_(options)
        , MaxDataWeight_(maxDataWeight)
        , Request_(std::move(request))
        , Invoker_(std::move(invoker))
        , MemoryTracker_(std::move(memoryTracker))
        , Logger(logger
            .WithTag("TabletId", TabletInfo_->TabletId))
        , IsTrivial_(IsUpperTimestampReached(Options_, Request_.Progress, Logger))
        , ReplicationProgress_(std::move(Request_.Progress))
        , ReplicationRowIndex_(Request_.StartReplicationRowIndex)
    { }

    ~TTabletPullRowsSession()
    {
        if (MemoryTracker_ && !IsTrivial_ && ResultOrError_.IsOK() && ResultOrError_.Value()) {
            MemoryTracker_->Release(ResultOrError_.Value()->GetTotalSize());
        }
    }

    TFuture<void> RunRequest()
    {
        return DoPullRows();
    }

    TTabletInfoPtr GetTabletInfo() const
    {
        return TabletInfo_;
    }

    const TReplicationProgress& GetReplicationProgress() const
    {
        return ReplicationProgress_;
    }

    std::optional<i64> GetEndReplicationRowIndex() const
    {
        return ReplicationRowIndex_;
    }

    i64 GetRowCount() const
    {
        return RowCount_;
    }

    i64 GetDataWeight() const
    {
        return DataWeight_;
    }

    std::vector<TTypeErasedRow> GetRows(TTimestamp maxTimestamp, const TRowBufferPtr& outputRowBuffer)
    {
        return DoGetRows(maxTimestamp, outputRowBuffer);
    }

    const TErrorOr<TQueryServiceProxy::TRspPullRowsPtr>& GetResultOrError() const
    {
        return ResultOrError_;
    }

    bool IsTrivial() const
    {
        return IsTrivial_;
    }

    std::pair<TTimestamp, TTimestamp> GetResultTimestampRange() const
    {
        return MinResultTimestamp_ != MaxTimestamp
            ? std::pair(MinResultTimestamp_, MaxResultTimestamp_)
            : GetReplicationProgressMinMaxTimestamp(ReplicationProgress_);
    }

private:
    const IClientPtr Client_;
    const TTableSchemaPtr Schema_;
    const int TimestampColumnIndex_;
    const TTabletInfoPtr TabletInfo_;
    const bool Versioned_;
    const TPullRowsOptions& Options_;
    const i64 MaxDataWeight_;
    const TTabletRequest Request_;
    const IInvokerPtr Invoker_;
    const IMemoryUsageTrackerPtr MemoryTracker_;
    const NLogging::TLogger Logger;
    const bool IsTrivial_;

    TErrorOr<TQueryServiceProxy::TRspPullRowsPtr> ResultOrError_;

    TReplicationProgress ReplicationProgress_;
    std::optional<i64> ReplicationRowIndex_;
    i64 RowCount_ = 0;
    i64 DataWeight_ = 0;

    TTimestamp MinResultTimestamp_ = MaxTimestamp;
    TTimestamp MaxResultTimestamp_ = MinTimestamp;

    TFuture<void> DoPullRows()
    {
        if (IsTrivial_) {
            return OKFuture;
        }

        try {
            const auto& connection = Client_->GetNativeConnection();
            const auto& cellDirectory = connection->GetCellDirectory();
            const auto& networks = connection->GetNetworks();
            auto channel = CreateTabletReadChannel(
                Client_->GetChannelFactory(),
                *cellDirectory->GetDescriptorByCellIdOrThrow(TabletInfo_->CellId),
                Options_,
                networks);

            TQueryServiceProxy proxy(channel);
            auto timeout = Options_.Timeout.value_or(connection->GetConfig()->DefaultPullRowsTimeout);
            proxy.SetDefaultTimeout(timeout);
            auto req = proxy.PullRows();
            req->set_request_codec(ToProto(connection->GetConfig()->LookupRowsRequestCodec));
            req->set_response_codec(ToProto(connection->GetConfig()->LookupRowsResponseCodec));
            req->set_mount_revision(ToProto(TabletInfo_->MountRevision));
            req->set_max_rows_per_read(Options_.TabletRowsPerRead);
            req->set_max_data_weight(MaxDataWeight_);
            req->set_upper_timestamp(ToProto(Options_.UpperTimestamp));
            req->set_max_allowed_commit_instant(ToProto(Options_.MaxTransactionCommitInstant));
            ToProto(req->mutable_tablet_id(), TabletInfo_->TabletId);
            ToProto(req->mutable_cell_id(), TabletInfo_->CellId);
            ToProto(req->mutable_start_replication_progress(), ReplicationProgress_);
            ToProto(req->mutable_upstream_replica_id(), Options_.UpstreamReplicaId);
            if (ReplicationRowIndex_.has_value()) {
                req->set_start_replication_row_index(*ReplicationRowIndex_);
            }
            ToProto(req->mutable_puller_tablet_id(), Options_.SelfTabletId);

            auto* ext = req->Header().MutableExtension(NQueryClient::NProto::TReqExecuteExt::req_execute_ext);
            ext->set_execution_tag(ToString(Options_.SelfTabletId));

            YT_TLOG_DEBUG("Issuing pull rows request")
                .With("Progress", ReplicationProgress_)
                .With("StartRowIndex", ReplicationRowIndex_);

            return req->Invoke()
                .Apply(BIND(&TTabletPullRowsSession::OnPullRowsResponse, MakeWeak(this))
                    .AsyncVia(Invoker_));

        } catch (const std::exception& ex) {
            OnPullRowsResponse(TError("Failed to prepare request").With(ex));
            return OKFuture;
        }
    }

    void OnPullRowsResponse(const TErrorOr<TQueryServiceProxy::TRspPullRowsPtr>& resultOrError)
    {
        ResultOrError_ = resultOrError;
        if (!resultOrError.IsOK()) {
            YT_TLOG_DEBUG("Pull rows request failed")
                .With(resultOrError);
            return;
        }

        const auto& result = resultOrError.Value();
        if (MemoryTracker_) {
            MemoryTracker_->Acquire(result->GetTotalSize());
        }

        ReplicationProgress_ = FromProto<TReplicationProgress>(result->end_replication_progress());
        if (result->has_end_replication_row_index()) {
            ReplicationRowIndex_ = result->end_replication_row_index();
        } else {
            ReplicationRowIndex_.reset();
        }

        DataWeight_ += result->data_weight();
        RowCount_ += result->row_count();

        YT_TLOG_DEBUG("Got pull rows response")
            .With("RowCount", result->row_count())
            .With("DataWeight", result->data_weight())
            .With("EndReplicationRowIndex", ReplicationRowIndex_)
            .With("Progress", ReplicationProgress_);
    }

    std::vector<TTypeErasedRow> DoGetRows(TTimestamp maxTimestamp, const TRowBufferPtr& outputRowBuffer)
    {
        if (IsTrivial_ || !ResultOrError_.IsOK()) {
            return {};
        }

        auto* responseCodec = NCompression::GetCodec(Client_->GetNativeConnection()->GetConfig()->LookupRowsResponseCodec);
        auto responseData = responseCodec->Decompress(ResultOrError_.Value()->Attachments()[0]);
        auto reader = CreateWireProtocolReader(responseData, outputRowBuffer);
        auto resultSchemaData = IWireProtocolReader::GetSchemaData(*Schema_, TColumnFilter());

        if (Versioned_) {
            return ReadVersionedRows(maxTimestamp, std::move(reader), resultSchemaData);
        } else {
            return ReadUnversionedRows(maxTimestamp, std::move(reader), resultSchemaData);
        }
    }

    std::vector<TTypeErasedRow> ReadVersionedRows(
        TTimestamp maxTimestamp,
        std::unique_ptr<IWireProtocolReader> reader,
        const TSchemaData& schemaData)
    {
        std::vector<TTypeErasedRow> rows;
        while (!reader->IsFinished()) {
            auto row = reader->ReadVersionedRow(schemaData, true);
            auto rowTimestamp = ExtractTimestampFromPulledRow(row);

            if (rowTimestamp > maxTimestamp) {
                ReplicationRowIndex_.reset();
                break;
            }

            MaxResultTimestamp_ = rowTimestamp;
            if (MinResultTimestamp_ == MaxTimestamp) {
                MinResultTimestamp_ = rowTimestamp;
            }

            rows.push_back(row.ToTypeErasedRow());
        }

        return rows;
    }

    std::vector<TTypeErasedRow> ReadUnversionedRows(
        TTimestamp maxTimestamp,
        std::unique_ptr<IWireProtocolReader> reader,
        const TSchemaData& schemaData)
    {
        std::vector<TTypeErasedRow> rows;
        while (!reader->IsFinished()) {
            auto row = reader->ReadSchemafulRow(schemaData, true);
            auto rowTimestamp = FromUnversionedValue<NTransactionClient::TTimestamp>(row[TimestampColumnIndex_]);
            if (rowTimestamp > maxTimestamp) {
                ReplicationRowIndex_.reset();
                break;
            }

            MaxResultTimestamp_ = rowTimestamp;
            if (MinResultTimestamp_ == MaxTimestamp) {
                MinResultTimestamp_ = rowTimestamp;
            }

            rows.push_back(row.ToTypeErasedRow());
        }
        return rows;
    }

    static bool IsUpperTimestampReached(const TPullRowsOptions& options, const TReplicationProgress& progress, const TLogger& logger)
    {
        const auto& Logger = logger;

        if (options.UpperTimestamp == NullTimestamp) {
            return false;
        }

        auto progressMinTimestamp = GetReplicationProgressMaxTimestamp(progress);
        if (progressMinTimestamp >= options.UpperTimestamp) {
            YT_TLOG_DEBUG("Skipping pulling rows because upper timestamp has been reached")
                .With("UpperTimestamp", options.UpperTimestamp)
                .With("ProgressMinTimestamp", progressMinTimestamp);
            return true;
        }

        return false;
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

TPullRowsResult TClient::DoPullRows(
    const TYPath& path,
    const TPullRowsOptions& options)
{
    const auto& tableMountCache = Connection_->GetTableMountCache();
    auto tableInfo = WaitFor(tableMountCache->GetTableInfo(path))
        .ValueOrThrow();

    tableInfo->ValidateDynamic();
    const auto& schema = tableInfo->Schemas[ETableSchemaKind::VersionedWrite];

    if (options.TableSchema) {
        ValidateTableSchemaUpdateInternal(
            *tableInfo->Schemas[ETableSchemaKind::Primary],
            *options.TableSchema,
            SchemaUpdateEnabledFeatures,
            /*isTableDynamic*/ true,
            /*isTableEmpty*/ false,
            /*allowAlterKeyColumnToAny*/ false,
            /*allowResetMaxInlineHunkSize*/ true);
    }

    auto& segments = options.ReplicationProgress.Segments;
    if (segments.empty()) {
        THROW_ERROR_EXCEPTION("Invalid replication progress: no segments");
    }
    if (segments.size() > 1 && options.OrderRowsByTimestamp) {
        THROW_ERROR_EXCEPTION("Invalid replication progress: more than one segment while ordering by timestamp requested");
    }

    YT_TLOG_DEBUG("Pulling rows")
        .With("OrderedByTimestamp", options.OrderRowsByTimestamp)
        .With("UpperTimestamp", options.UpperTimestamp)
        .With("Progress", options.ReplicationProgress)
        .With("StartRowIndexes", options.StartReplicationRowIndexes)
        .With("Sorted", tableInfo->IsSorted());

    auto getStartReplicationRowIndex = [&] (int tabletIndex) -> std::optional<i64> {
        const auto& tabletInfo = tableInfo->Tablets[tabletIndex];
        if (auto it = options.StartReplicationRowIndexes.find(tabletInfo->TabletId)) {
            return it->second;
        }
        return {};
    };

    int timestampColumnIndex = 0;
    std::vector<TTabletPullRowsSession::TTabletRequest> requests;
    if (tableInfo->IsSorted()) {
        int startIndex = tableInfo->GetTabletIndexForKey(segments[0].LowerKey.Get());
        std::vector<TUnversionedRow> pivotKeys{segments[0].LowerKey.Get()};

        for (int index = startIndex + 1; index < std::ssize(tableInfo->Tablets) && tableInfo->Tablets[index]->PivotKey < options.ReplicationProgress.UpperKey; ++index) {
            pivotKeys.push_back(tableInfo->Tablets[index]->PivotKey.Get());
        }
        auto progresses = ScatterReplicationProgress(options.ReplicationProgress, pivotKeys, options.ReplicationProgress.UpperKey.Get());
        YT_VERIFY(progresses.size() == pivotKeys.size());

        for (int index = startIndex; index < std::ssize(tableInfo->Tablets) && tableInfo->Tablets[index]->PivotKey < options.ReplicationProgress.UpperKey; ++index) {
            requests.push_back({
                .TabletIndex = index,
                .StartReplicationRowIndex = getStartReplicationRowIndex(index),
                .Progress = std::move(progresses[index - startIndex])
            });
        }
    } else {
        ValidateOrderedTabletReplicationProgress(options.ReplicationProgress);

        const auto& segments = options.ReplicationProgress.Segments;
        const auto& timestampColumn = schema->GetColumnOrThrow(TimestampColumnName);
        timestampColumnIndex = schema->GetColumnIndex(timestampColumn);

        int index = segments[0].LowerKey.GetCount() > 0
            ? FromUnversionedValue<i64>(segments[0].LowerKey[0])
            : 0;

        if (index >= std::ssize(tableInfo->Tablets)) {
            THROW_ERROR_EXCEPTION("Target queue has no corresponding tablet")
                .With("tablet_index", index)
                .With("tablet_count", std::ssize(tableInfo->Tablets));
        }

        requests.push_back({
            .TabletIndex = index,
            .StartReplicationRowIndex = getStartReplicationRowIndex(index),
            .Progress = options.ReplicationProgress,
        });
    }

    i64 dataWeight = options.MaxDataWeight;
    if (auto reservingTracker = options.MemoryTracker) {
        dataWeight = ReserveMemory(reservingTracker, dataWeight, requests.size());
    }

    // Raw response + parsed rows for each session.
    i64 dataWeightPerResponse = dataWeight / (2 * requests.size());

    struct TPullRowsOutputBufferTag { };
    auto outputRowBuffer = New<TRowBuffer>(
        TPullRowsOutputBufferTag(),
        TChunkedMemoryPool::DefaultStartChunkSize,
        options.MemoryTracker);

    std::vector<TIntrusivePtr<TTabletPullRowsSession>> sessions;
    std::vector<TFuture<void>> futureResults;
    sessions.reserve(requests.size());
    futureResults.reserve(requests.size());

    bool allTrivial = true;
    for (const auto& request : requests) {
        sessions.push_back(New<TTabletPullRowsSession>(
            this,
            schema,
            timestampColumnIndex,
            tableInfo->Tablets[request.TabletIndex],
            tableInfo->IsSorted(),
            options,
            request,
            Connection_->GetInvoker(),
            dataWeightPerResponse,
            options.MemoryTracker,
            Logger));
        allTrivial &= sessions.back()->IsTrivial();
        futureResults.push_back(sessions.back()->RunRequest());
    }

    WaitFor(AllSet(std::move(futureResults)))
        .ThrowOnError();

    TTimestamp maxTimestamp = MaxTimestamp;
    if (options.OrderRowsByTimestamp) {
        for (const auto& session : sessions) {
            if (session->GetReplicationProgress().Segments.size() != 1) {
                THROW_ERROR_EXCEPTION("Invalid replication progress in pull rows session")
                    .With("tablet_id", session->GetTabletInfo()->TabletId)
                    .With("replication_progress", session->GetReplicationProgress());
            }
            maxTimestamp = std::min(maxTimestamp, GetReplicationProgressMinTimestamp(session->GetReplicationProgress()));
        }
    }

    TPullRowsResult combinedResult;
    std::vector<TTypeErasedRow> resultRows;

    bool success = false;
    for (const auto& session : sessions) {
        bool isSessionGood = !session->IsTrivial() && session->GetResultOrError().IsOK();
        if (isSessionGood) {
            success = true;
        } else if (!session->GetResultOrError().IsOK()) {
            combinedResult.SubrequestErrors.push_back(session->GetResultOrError());
        }

        const auto& rows = session->GetRows(maxTimestamp, outputRowBuffer);
        resultRows.insert(resultRows.end(), rows.begin(), rows.end());

        const auto& replicationProgress = maxTimestamp == MaxTimestamp
            ? session->GetReplicationProgress()
            : LimitReplicationProgressByTimestamp(session->GetReplicationProgress(), maxTimestamp);
        combinedResult.ReplicationProgress.Segments.insert(
            combinedResult.ReplicationProgress.Segments.end(),
            replicationProgress.Segments.begin(),
            replicationProgress.Segments.end());

        if (auto endReplicationRowIndex = session->GetEndReplicationRowIndex()) {
            combinedResult.EndReplicationRowIndexes[session->GetTabletInfo()->TabletId] = *endReplicationRowIndex;
        }

        combinedResult.DataWeight += session->GetDataWeight();
        combinedResult.RowCount += session->GetRowCount();
        if (isSessionGood) {
            auto timestampRange = session->GetResultTimestampRange();
            // MinTimestamp could be greater than MaxTransactionCommitInstant
            // if there were no other records in the queue.
            if (TimestampToInstant(timestampRange.first).second <= options.MaxTransactionCommitInstant) {
                if (combinedResult.PullRowsMinTimestamp == NullTimestamp) {
                    combinedResult.PullRowsMinTimestamp = timestampRange.first;
                    combinedResult.PullRowsMaxTimestamp = timestampRange.second;
                } else {
                    combinedResult.PullRowsMaxTimestamp = std::max(
                        combinedResult.PullRowsMaxTimestamp,
                        timestampRange.second);
                    combinedResult.PullRowsMinTimestamp = std::min(
                        combinedResult.PullRowsMinTimestamp,
                        timestampRange.first);
                }
            }
        }
    }

    if (!allTrivial && !success) {
        TError error("All pull rows subrequests failed");
        for (const auto& session : sessions) {
            if (!session->GetResultOrError().IsOK()) {
                error.MutableInnerErrors()->push_back(session->GetResultOrError());
            }
        }

        THROW_ERROR_EXCEPTION(error);
    }

    // Return all excessively reserved memory to the parent tracker.
    sessions.clear();
    if (options.MemoryTracker) {
        options.MemoryTracker->ReleaseUnusedReservation();
    }

    if (tableInfo->IsSorted() && options.OrderRowsByTimestamp) {
        std::sort(resultRows.begin(), resultRows.end(), [&] (const auto& lhs, const auto& rhs) {
            return ExtractTimestampFromPulledRow(TVersionedRow(lhs)) < ExtractTimestampFromPulledRow(TVersionedRow(rhs));
        });
    }

    CanonizeReplicationProgress(&combinedResult.ReplicationProgress);
    combinedResult.ReplicationProgress.UpperKey = options.ReplicationProgress.UpperKey;
    combinedResult.Rowset = CreateRowset(
        schema,
        MakeSharedRange(std::move(resultRows), std::move(outputRowBuffer)));
    combinedResult.Versioned = tableInfo->IsSorted();

    YT_TLOG_DEBUG("Pulled rows")
        .With("ReplicationProgress", combinedResult.ReplicationProgress)
        .With("EndRowIndexes", combinedResult.EndReplicationRowIndexes);

    return combinedResult;
}

IChannelPtr TClient::GetChaosChannelByCellId(TCellId cellId, EPeerKind peerKind)
{
    return GetNativeConnection()->GetChaosChannelByCellId(cellId, peerKind);
}

IChannelPtr TClient::GetChaosChannelByCellTag(TCellTag cellTag, EPeerKind peerKind)
{
    return GetNativeConnection()->GetChaosChannelByCellTag(cellTag, peerKind);
}

IChannelPtr TClient::GetChaosChannelByObjectIdOrThrow(TChaosObjectId chaosObjectId, EPeerKind peerKind)
{
    return GetNativeConnection()->GetChaosChannelByObjectIdOrThrow(chaosObjectId, peerKind);
}

TChaosLeasePtr TClient::DoGetChaosLease(
    TChaosLeaseId chaosLeaseId,
    const TGetChaosLeaseOptions& options)
{
    if (!options.BypassCache && Connection_->GetStaticConfig()->ChaosLeaseCache) {
        return WaitForFast(Connection_->GetChaosLeaseCache()->GetChaosLease(chaosLeaseId))
            .ValueOrThrow();
    }

    auto channel = GetChaosChannelByObjectIdOrThrow(chaosLeaseId);
    auto proxy = TChaosNodeServiceProxy(std::move(channel));
    proxy.SetDefaultTimeout(options.Timeout.value_or(Connection_->GetConfig()->DefaultChaosNodeServiceTimeout));

    auto req = proxy.GetChaosLease();
    ToProto(req->mutable_chaos_lease_id(), chaosLeaseId);

    auto rsp = WaitFor(req->Invoke())
        .ValueOrThrow();

    auto chaosLease = New<TChaosLease>();
    FromProto(chaosLease.Get(), *rsp);

    YT_TLOG_DEBUG("Got chaos lease")
        .With("ChaosLeaseId", chaosLeaseId);

    return chaosLease;
}

TReplicationCardPtr TClient::DoGetReplicationCard(
    TReplicationCardId replicationCardId,
    const TGetReplicationCardOptions& options)
{
    if (!options.BypassCache) {
        const auto& replicationCardCache = GetReplicationCardCache();
        auto replicationCardFuture = replicationCardCache->GetReplicationCard({
            .CardId = replicationCardId,
            .FetchOptions = static_cast<const TReplicationCardFetchOptions&>(options)
        });
        return WaitForFast(replicationCardFuture)
            .ValueOrThrow();
    }

    auto channel = GetChaosChannelByObjectIdOrThrow(replicationCardId, EPeerKind::LeaderOrFollower);
    auto proxy = TChaosNodeServiceProxy(std::move(channel));
    proxy.SetDefaultTimeout(options.Timeout.value_or(Connection_->GetConfig()->DefaultChaosNodeServiceTimeout));

    auto req = proxy.GetReplicationCard();
    ToProto(req->mutable_replication_card_id(), replicationCardId);
    ToProto(req->mutable_fetch_options(), static_cast<const TReplicationCardFetchOptions&>(options));

    auto rsp = WaitFor(req->Invoke())
        .ValueOrThrow();

    auto replicationCard = New<TReplicationCard>();
    FromProto(replicationCard.Get(), rsp->replication_card());

    YT_TLOG_DEBUG("Got replication card")
        .With("ReplicationCardId", replicationCardId)
        .With("ReplicationCard", *replicationCard);

    return replicationCard;
}

void TClient::DoUpdateChaosTableReplicaProgress(
    TReplicaId replicaId,
    const TUpdateChaosTableReplicaProgressOptions& options)
{
    auto replicationCardId = ReplicationCardIdFromReplicaId(replicaId);
    auto channel = GetChaosChannelByObjectIdOrThrow(replicationCardId);
    auto proxy = TChaosNodeServiceProxy(std::move(channel));
    proxy.SetDefaultTimeout(options.Timeout.value_or(Connection_->GetConfig()->DefaultChaosNodeServiceTimeout));

    auto req = proxy.UpdateTableReplicaProgress();
    SetMutationId(req, options);
    ToProto(req->mutable_replication_card_id(), replicationCardId);
    ToProto(req->mutable_replica_id(), replicaId);
    ToProto(req->mutable_replication_progress(), options.Progress);
    req->set_force(options.Force);

    WaitFor(req->Invoke())
        .ThrowOnError();
}

void TClient::DoAlterReplicationCard(
    TReplicationCardId replicationCardId,
    const TAlterReplicationCardOptions& options)
{
    if (options.ReplicatedTableOptions && options.EnableReplicatedTableTracker) {
        THROW_ERROR_EXCEPTION(
            "Cannot alter replication card %v: only one of \"replicated_table_options\" "
            "and \"enable_replicated_table_tracker\" could be specified",
            replicationCardId);
    }

    auto channel = GetChaosChannelByObjectIdOrThrow(replicationCardId);
    auto proxy = TChaosNodeServiceProxy(std::move(channel));
    proxy.SetDefaultTimeout(options.Timeout.value_or(Connection_->GetConfig()->DefaultChaosNodeServiceTimeout));

    auto req = proxy.AlterReplicationCard();
    SetMutationId(req, options);
    ToProto(req->mutable_replication_card_id(), replicationCardId);

    if (options.ReplicatedTableOptions) {
        req->set_replicated_table_options(ToProto(ConvertToYsonString(options.ReplicatedTableOptions)));
    }
    if (options.EnableReplicatedTableTracker) {
        req->set_enable_replicated_table_tracker(*options.EnableReplicatedTableTracker);
    }
    if (options.ReplicationCardCollocationId) {
        ToProto(req->mutable_replication_card_collocation_id(), *options.ReplicationCardCollocationId);
    }
    if (options.CollocationOptions) {
        req->set_collocation_options(ToProto(ConvertToYsonString(options.CollocationOptions)));
    }
    if (options.CreateSecondaryIndex) {
        req->set_create_secondary_index(ConvertToYsonString(options.CreateSecondaryIndex).ToString());
    }
    if (options.DestroySecondaryIndex) {
        ToProto(req->mutable_destroy_secondary_index(), options.DestroySecondaryIndex);
    }
    if (options.ProgressSecondaryIndexCorrespondence) {
        req->set_progress_secondary_index_correspondence(ConvertToYsonString(options.ProgressSecondaryIndexCorrespondence).ToString());
    }

    auto result = WaitFor(req->Invoke());

    if (!result.IsOK() &&
        result.FindMatching(NChaosClient::EErrorCode::ReplicationCollocationNotKnown) &&
        Connection_->GetConfig()->EnableDistributedReplicationCollocationAttachment)
    {
        YT_VERIFY(options.ReplicationCardCollocationId);
        auto collocationId = *options.ReplicationCardCollocationId;

        YT_TLOG_DEBUG("Failed to attach replication card to collocation in local mode, trying distributed mode")
            .With("ReplicationCardId", replicationCardId)
            .With("CollocationId", collocationId);

        if (options.ReplicatedTableOptions || options.EnableReplicatedTableTracker || options.CollocationOptions) {
            THROW_ERROR_EXCEPTION("Could not alter replication card since it requires forced migration and too many options are set")
                .With("replicated_table_options", options.ReplicatedTableOptions)
                .With("enable_replicated_table_tracker", options.EnableReplicatedTableTracker)
                .With("collocation_options", options.CollocationOptions);
        }

        const auto& residencyCache = Connection_->GetChaosResidencyCache();
        auto cellTags = WaitFor(AllSucceeded(std::vector<TFuture<TCellTag>>{
            residencyCache->GetChaosResidency(replicationCardId),
            residencyCache->GetChaosResidency(collocationId)
        }))
            .ValueOrThrow();
        auto replicationCardCellTag = cellTags[0];
        auto collocationCellTag = cellTags[1];

        const auto& cellDirectory = Connection_->GetCellDirectory();
        auto getCellId = [&] (auto cellTag, TStringBuf description) {
            auto descriptor = cellDirectory->FindDescriptorByCellTag(cellTag);
            if (!descriptor) {
                THROW_ERROR_EXCEPTION("Chaos cell for %v is absent from cell directory",
                    description)
                    .With("cell_tag", cellTag);
            }

            return descriptor->CellId;
        };

        auto replicationCardCellId = getCellId(replicationCardCellTag, "replication card");
        auto collocationCellId = getCellId(collocationCellTag, "replication card collocation");

        if (replicationCardCellId == collocationCellId) {
            THROW_ERROR_EXCEPTION("Failed to attach replication card to collocation in distributed mode:"
                " they are located on the same chaos cell")
                .With("replication_card_id", replicationCardId)
                .With("replication_card_collocation_id", collocationId)
                .With("replication_card_cell_id", replicationCardCellId)
                .With("replication_card_collocation_cell_id", collocationCellId);
        }

        YT_TLOG_DEBUG("Attaching replication card to collocation in distributed mode")
            .With("ReplicationCardId", replicationCardId)
            .With("ReplicationCardCellId", replicationCardCellId)
            .With("CollocationId", collocationId)
            .With("CollocationCellId", collocationCellId);

        auto transaction = WaitFor(StartNativeTransaction(ETransactionType::Tablet, {}))
            .ValueOrThrow();

        {
            NChaosClient::NProto::TReqAttachReplicationCardToRemoteCollocation req;
            ToProto(req.mutable_replication_card_id(), replicationCardId);
            ToProto(req.mutable_replication_card_collocation_id(), collocationId);
            ToProto(req.mutable_replication_card_cell_id(), replicationCardCellId);
            ToProto(req.mutable_replication_card_collocation_cell_id(), collocationCellId);
            auto actionData = MakeTransactionActionData(req);
            transaction->AddAction(replicationCardCellId, actionData);
            transaction->AddAction(collocationCellId, actionData);
        }

        // NB: Make replication card cell lazy coordinator to avoid race between collocation commit and hive message
        TTransactionCommitOptions commitOptions;
        commitOptions.CoordinatorCellId = replicationCardCellId;
        commitOptions.Force2PC = true;
        commitOptions.CoordinatorCommitMode = ETransactionCoordinatorCommitMode::Lazy;
        auto result = WaitFor(transaction->Commit(commitOptions));

        if (!result.IsOK()) {
            THROW_ERROR_EXCEPTION("Failed to attach replication card to collocation in distributed mode")
                .With("replication_card_id", replicationCardId)
                .With("replication_card_collocation_id", options.ReplicationCardCollocationId)
                .With("replication_card_cell_id", replicationCardCellId)
                .With("replication_card_collocation_cell_id", collocationCellId)
                .With(result);
        }

        YT_TLOG_DEBUG("Attached replication card to collocation in distributed mode")
            .With("ReplicationCardId", replicationCardId)
            .With("ReplicationCardCellId", replicationCardCellId)
            .With("CollocationId", collocationId)
            .With("CollocationCellId", collocationCellId);
    } else {
        result.ThrowOnError();
    }
}

IPrerequisitePtr TClient::DoAttachChaosLease(
    TChaosLeaseId chaosLeaseId,
    const TChaosLeaseAttachOptions& options)
{
    auto timeoutPath = Format("%v/@timeout", FromObjectId(chaosLeaseId));
    auto timeoutNode = WaitFor(GetNode(timeoutPath, {}))
        .ValueOrThrow();
    auto timeout = ConvertTo<TDuration>(timeoutNode);

    auto chaosLease = CreateChaosLease(
        this,
        chaosLeaseId,
        timeout,
        options.PingAncestors,
        Logger);

    if (options.Ping) {
        WaitFor(chaosLease->Ping({}))
            .ThrowOnError();
    }

    return chaosLease;
}

IPrerequisitePtr TClient::DoStartChaosLease(
    const TChaosLeaseStartOptions& /*options*/)
{
    THROW_ERROR_EXCEPTION("Use CreateNode to start chaos leases");
}

void TClient::DoPingChaosLease(
    TChaosLeaseId chaosLeaseId,
    const TChaosLeasePingOptions& options)
{
    auto channel = options.UseChaosCache
        ? ChaosCacheChannel_
        : GetChaosChannelByObjectIdOrThrow(chaosLeaseId);

    if (!channel) {
        THROW_ERROR_EXCEPTION("Chaos cache is not configured");
    }

    auto proxy = TChaosNodeServiceProxy(std::move(channel));

    auto req = proxy.PingChaosLease();
    req->SetTimeout(options.Timeout.value_or(Connection_->GetConfig()->DefaultChaosNodeServiceTimeout));
    ToProto(req->mutable_chaos_lease_id(), chaosLeaseId);
    req->set_ping_ancestors(options.PingAncestors);

    if (options.UseChaosCache) {
        SetChaosCacheStickyGroupBalancingHint(
            chaosLeaseId,
            req->Header().MutableExtension(NRpc::NProto::TBalancingExt::balancing_ext));
    }

    WaitFor(req->Invoke())
        .ThrowOnError();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NApi::NNative
