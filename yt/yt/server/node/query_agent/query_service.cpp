#include "query_executor.h"
#include "query_service.h"
#include "public.h"
#include "private.h"
#include "tablet_replication_log_reader.h"
#include "session_manager.h"
#include "session.h"
#include "helpers.h"
#include "multiread_request_queue_provider.h"

#include <yt/yt/server/node/cluster_node/config.h>
#include <yt/yt/server/node/cluster_node/dynamic_config_manager.h>
#include <yt/yt/server/node/cluster_node/master_connector.h>

#include <yt/yt/server/node/query_agent/config.h>

#include <yt/yt/server/node/tablet_node/bootstrap.h>
#include <yt/yt/server/node/tablet_node/error_manager.h>
#include <yt/yt/server/node/tablet_node/error_reporting_service_base.h>
#include <yt/yt/server/node/tablet_node/fetch_rows.h>
#include <yt/yt/server/node/tablet_node/helpers.h>
#include <yt/yt/server/node/tablet_node/lookup.h>
#include <yt/yt/server/node/tablet_node/master_connector.h>
#include <yt/yt/server/node/tablet_node/puller_replica_cache.h>
#include <yt/yt/server/node/tablet_node/replication_log.h>
#include <yt/yt/server/node/tablet_node/store.h>
#include <yt/yt/server/node/tablet_node/tablet.h>
#include <yt/yt/server/node/tablet_node/tablet_manager.h>
#include <yt/yt/server/node/tablet_node/tablet_reader.h>
#include <yt/yt/server/node/tablet_node/tablet_slot.h>
#include <yt/yt/server/node/tablet_node/tablet_snapshot_store.h>

#include <yt/yt/server/lib/misc/profiling_helpers.h>

#include <yt/yt/server/lib/tablet_node/config.h>

#include <yt/yt/client/chaos_client/helpers.h>
#include <yt/yt/client/chaos_client/replication_card_serialization.h>

#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_options.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_statistics.h>

#include <yt/yt/ytlib/node_tracker_client/channel.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/client/node_tracker_client/node_directory.h>

#include <yt/yt/library/query/base/query.h>

#include <yt/yt/library/query/distributed/public.h>

#include <yt/yt/library/query/engine_api/evaluator.h>
#include <yt/yt/library/query/engine_api/query_engine_config.h>

#include <yt/yt/ytlib/query_client/query_service_proxy.h>
#include <yt/yt/ytlib/query_client/functions_cache.h>

#include <yt/yt/ytlib/misc/memory_usage_tracker.h>

#include <yt/yt/ytlib/api/native/config.h>

#include <yt/yt/client/api/internal_client.h>

#include <yt/yt/client/query_client/query_statistics.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/row_batch.h>
#include <yt/yt/client/table_client/timestamped_schema_helpers.h>
#include <yt/yt/client/table_client/tracked_memory_chunk_provider.h>
#include <yt/yt/client/table_client/unversioned_writer.h>
#include <yt/yt/client/table_client/versioned_reader.h>
#include <yt/yt/client/table_client/wire_protocol.h>

#include <yt/yt/core/compression/codec.h>

#include <yt/yt/core/concurrency/scheduler.h>
#include <yt/yt/core/concurrency/two_level_fair_share_thread_pool.h>

#include <yt/yt/core/misc/async_expiring_cache.h>
#include <yt/yt/core/misc/finally.h>
#include <yt/yt/core/misc/protobuf_helpers.h>
#include <yt/yt/core/misc/tls_cache.h>

#include <yt/yt/core/rpc/overload_controlling_service_base.h>
#include <yt/yt/core/rpc/service_detail.h>

#include <yt/yt/core/ytree/ypath_proxy.h>

namespace NYT::NQueryAgent {

using namespace NChaosClient;
using namespace NChunkClient;
using namespace NClusterNode;
using namespace NCompression;
using namespace NConcurrency;
using namespace NHydra;
using namespace NObjectClient;
using namespace NProfiling;
using namespace NQueryClient;
using namespace NRpc;
using namespace NServer;
using namespace NTableClient;
using namespace NTabletClient;
using namespace NTabletNode;
using namespace NTracing;
using namespace NYTree;
using namespace NYson;

using NChunkClient::NProto::TMiscExt;
using NQueryClient::TDistributedSessionId;
using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

// COMPAT(ifsmirnov)
static constexpr i64 MaxRowsPerRemoteDynamicStoreRead = 1024;

static const std::string DefaultQLExecutionPoolName = "default";
static const std::string DefaultQLExecutionTag = "default";

static const std::string DefaultPullRowsPoolName = "$chaos_pull_rows";
static const std::string DefaultPullRowsTag = "default";

////////////////////////////////////////////////////////////////////////////////

template <class T>
T ExecuteRequestWithRetries(
    int maxRetries,
    const NLogging::TLogger& logger,
    const std::function<T()>& callback)
{
    const auto& Logger = logger;
    std::vector<TError> errors;
    for (int retryIndex = 0; retryIndex < maxRetries; ++retryIndex) {
        try {
            return callback();
        } catch (const std::exception& ex) {
            auto error = TError(ex);
            if (IsRetriableQueryError(error)) {
                YT_TLOG_INFO("Request failed, retrying")
                    .With(error);
                errors.push_back(error);
                continue;
            } else {
                throw;
            }
        }
    }
    THROW_ERROR_EXCEPTION("Request failed after %v retries", maxRetries)
        .With(errors);
}

////////////////////////////////////////////////////////////////////////////////

void ValidateColumnFilterContainsAllKeyColumns(
    const TColumnFilter& columnFilter,
    const TTableSchema& schema)
{
    if (columnFilter.IsUniversal()) {
        return;
    }

    for (int columnIndex = 0; columnIndex < schema.GetKeyColumnCount(); ++columnIndex) {
        if (!columnFilter.ContainsIndex(columnIndex)) {
            THROW_ERROR_EXCEPTION("Column filter does not contain key column %v with index %v",
                schema.Columns()[columnIndex].GetDiagnosticNameString(),
                columnIndex);
        }
    }
}

//! Returns the number of rows of an ordered tablet that reside in chunk stores
//! (including trimmed ones); returns null for sorted tablets.
//! NB: Store flushes are coordinated by master, so this never exceeds master's @flushed_row_count.
std::optional<i64> GetFlushedRowCount(const NTabletNode::TTabletSnapshotPtr& tabletSnapshot)
{
    if (tabletSnapshot->PhysicalSchema->IsSorted()) {
        return std::nullopt;
    }

    const auto& stores = tabletSnapshot->OrderedStores;
    for (auto it = stores.rbegin(); it != stores.rend(); ++it) {
        const auto& store = *it;
        if (!store->IsDynamic()) {
            return store->GetStartingRowIndex() + store->GetRowCount();
        }
    }

    // No chunk stores: either all of them have been trimmed or nothing has been flushed yet.
    return stores.empty()
        ? tabletSnapshot->TotalRowCount
        : stores.front()->GetStartingRowIndex();
}

////////////////////////////////////////////////////////////////////////////////

class TQueryService
    : public TErrorReportingServiceBase<TOverloadControllingServiceBase<TServiceBase>>
{
public:
    TQueryService(
        TQueryAgentConfigPtr config,
        NTabletNode::IBootstrap* bootstrap)
        : TErrorReportingServiceBase(
            bootstrap,
            // TOverloadControllingServiceBase:
            bootstrap->GetOverloadController(),
            // TServiceBase:
            bootstrap->GetQueryPoolInvoker(
                DefaultQLExecutionPoolName,
                DefaultQLExecutionTag),
            TQueryServiceProxy::GetDescriptor(),
            QueryAgentLogger(),
            TServiceOptions{
                .Authenticator = bootstrap->GetNativeAuthenticator(),
            })
        , Config_(config)
        , Bootstrap_(bootstrap)
        , FunctionImplCache_(CreateFunctionImplCache(
            config->FunctionImplCache,
            bootstrap->GetClient()))
        , Evaluator_(CreateEvaluator(Config_, QueryAgentProfiler()))
        , MemoryTracker_(
            Bootstrap_
                ->GetNodeMemoryUsageTracker()
                ->WithCategory(EMemoryCategory::Query))
        , PullRowsMemoryTracker_(
                        Bootstrap_
                ->GetNodeMemoryUsageTracker()
                ->WithCategory(EMemoryCategory::ChaosReplicationOutgoing))
        , DistributedSessionManager_(CreateDistributedSessionManager(
            bootstrap->GetQueryPoolInvoker(DefaultQLExecutionPoolName, DefaultQLExecutionTag)))
        , RejectUponThrottlerOverdraft_(Config_->RejectUponThrottlerOverdraft)
        , RejectInMemoryRequestsUponThrottlerOverdraft_(Config_->RejectUponThrottlerOverdraft)
        , MaxPullQueueResponseDataWeight_(Config_->MaxPullQueueResponseDataWeight)
        , AccountUserBackendOutTraffic_(Config_->AccountUserBackendOutTraffic)
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Execute)
            .SetCancelable(true)
            .SetInvokerProvider(BIND(&TQueryService::GetExecuteInvoker, Unretained(this)))
            .SetHandleMethodError(true)
            .SetPooled(false));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Multiread)
            .SetCancelable(true)
            .SetInvokerProvider(BIND(&TQueryService::GetMultireadInvoker, Unretained(this)))
            .SetRequestQueueProvider(MultireadRequestQueueProvider_)
            .SetHandleMethodError(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(PullRows)
            .SetCancelable(true)
            .SetInvokerProvider(BIND(&TQueryService::GetPullRowsInvoker, Unretained(this)))
            .SetHandleMethodError(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(GetTabletInfo)
            .SetInvoker(Bootstrap_->GetTabletLookupPoolInvoker())
            .SetHandleMethodError(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(ReadDynamicStore)
            .SetCancelable(true)
            .SetStreamingEnabled(true)
            .SetResponseCodec(NCompression::ECodec::Lz4)
            .SetHandleMethodError(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(FetchTabletStores)
            .SetInvoker(Bootstrap_->GetTabletFetchPoolInvoker())
            .SetHandleMethodError(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(FetchTableRows)
            .SetInvoker(Bootstrap_->GetTableRowFetchPoolInvoker())
            .SetHandleMethodError(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(GetOrderedTabletSafeTrimRowCount)
            .SetInvoker(Bootstrap_->GetTableRowFetchPoolInvoker())
            .SetHandleMethodError(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(CreateDistributedSession)
            .SetInvokerProvider(BIND(&TQueryService::GetExecuteInvoker, Unretained(this)))
            .SetHandleMethodError(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(PingDistributedSession)
            .SetInvokerProvider(BIND(&TQueryService::GetExecuteInvoker, Unretained(this)))
            .SetHandleMethodError(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(CloseDistributedSession)
            .SetInvokerProvider(BIND(&TQueryService::GetExecuteInvoker, Unretained(this)))
            .SetHandleMethodError(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(PushRowset)
            .SetCancelable(true)
            .SetInvokerProvider(BIND(&TQueryService::GetExecuteInvoker, Unretained(this)))
            .SetHandleMethodError(true));

        Bootstrap_->GetDynamicConfigManager()->SubscribeBeforeConfigChanged(BIND(
            &TQueryService::OnDynamicConfigChanged,
            MakeWeak(this)));
        SubscribeLoadAdjusted();
    }

private:
    const TQueryAgentConfigPtr Config_;
    NTabletNode::IBootstrap* const Bootstrap_;

    const TFunctionImplCachePtr FunctionImplCache_;
    const IEvaluatorPtr Evaluator_;
    const IMemoryUsageTrackerPtr MemoryTracker_;
    const IMemoryUsageTrackerPtr PullRowsMemoryTracker_;
    const TMemoryProviderMapByTagPtr MemoryProvider_ = New<TMemoryProviderMapByTag>();
    const IRequestQueueProviderPtr MultireadRequestQueueProvider_ = CreateMultireadRequestQueueProvider();
    const IDistributedSessionManagerPtr DistributedSessionManager_;

    std::atomic<bool> RejectUponThrottlerOverdraft_;
    std::atomic<bool> RejectInMemoryRequestsUponThrottlerOverdraft_;
    std::atomic<i64> MaxPullQueueResponseDataWeight_;
    std::atomic<bool> AccountUserBackendOutTraffic_;
    std::atomic<bool> UseQueryPoolForLookups_;
    std::atomic<bool> UseQueryPoolForInMemoryLookups_;
    std::atomic<bool> UseQueryPoolForPullRows_;

    NProfiling::TCounter TabletErrorCountCounter_ = QueryAgentProfiler().Counter("/get_tablet_infos/errors/count");
    NProfiling::TCounter TabletErrorSizeCounter_ = QueryAgentProfiler().Counter("/get_tablet_infos/errors/byte_size");

    IInvokerPtr GetExecuteInvoker(const NRpc::NProto::TRequestHeader& requestHeader)
    {
        const auto& ext = requestHeader.GetExtension(NQueryClient::NProto::TReqExecuteExt::req_execute_ext);

        auto tag = ext.has_execution_tag()
            ? ext.execution_tag()
            : DefaultQLExecutionTag;

        auto poolName = ext.has_execution_pool()
            ? ext.execution_pool()
            : DefaultQLExecutionPoolName;

        return Bootstrap_->GetQueryPoolInvoker(poolName, tag);
    }

    IInvokerPtr GetMultireadInvoker(const NRpc::NProto::TRequestHeader& requestHeader)
    {
        const auto& ext = requestHeader.GetExtension(NQueryClient::NProto::TReqMultireadExt::req_multiread_ext);
        auto inMemoryMode = FromProto<EInMemoryMode>(ext.in_memory_mode());
        bool definitelyNotInMemory = (inMemoryMode == EInMemoryMode::None) || (ext.has_has_hunk_columns() && ext.has_hunk_columns());
        bool definitelyInMemory = (inMemoryMode != EInMemoryMode::None) && (ext.has_has_hunk_columns() && !ext.has_hunk_columns());

        bool useQueryPoolForLookups = UseQueryPoolForLookups_.load();
        bool useQueryPoolForInMemoryLookups = UseQueryPoolForInMemoryLookups_.load();

        if ((definitelyNotInMemory && useQueryPoolForLookups) ||
            (definitelyInMemory && useQueryPoolForInMemoryLookups))
        {
            std::string tag;
            std::string poolName;
            if (requestHeader.HasExtension(NQueryClient::NProto::TReqExecuteExt::req_execute_ext)) {
                const auto& executeExt = requestHeader.GetExtension(NQueryClient::NProto::TReqExecuteExt::req_execute_ext);
                tag = executeExt.has_execution_tag()
                    ? executeExt.execution_tag()
                    : DefaultQLExecutionTag;

                poolName = executeExt.has_execution_pool()
                    ? executeExt.execution_pool()
                    : DefaultQLExecutionPoolName;
            } else {
                tag = DefaultQLExecutionTag;
                poolName = DefaultQLExecutionPoolName;
            }

            return Bootstrap_->GetQueryPoolInvoker(poolName, tag);
        } else {
            return Bootstrap_->GetTabletLookupPoolInvoker();
        }
    }

    IInvokerPtr GetPullRowsInvoker(const NRpc::NProto::TRequestHeader& requestHeader)
    {
        std::string tag;
        if (requestHeader.HasExtension(NQueryClient::NProto::TReqExecuteExt::req_execute_ext)) {
            const auto& executeExt = requestHeader.GetExtension(
                NQueryClient::NProto::TReqExecuteExt::req_execute_ext);

            tag = executeExt.has_execution_tag()
                ? executeExt.execution_tag()
                : DefaultPullRowsTag;
        } else {
            tag = DefaultPullRowsTag;
        }

        if (UseQueryPoolForPullRows_.load()) {
            return Bootstrap_->GetQueryPoolInvoker(DefaultPullRowsPoolName, tag);
        } else {
            return Bootstrap_->GetPullRowsInvoker(tag);
        }
    }

    static i64 GetAttachmentBytes(const auto& response)
    {
        return GetByteSize(response->Attachments());
    }

    const IThroughputThrottlerPtr& GetUserBackendOutThrottler() const
    {
        if (AccountUserBackendOutTraffic_.load(std::memory_order::relaxed)) {
            return Bootstrap_->GetOutThrottler(EWorkloadCategory::UserInteractive);
        }

        static const IThroughputThrottlerPtr UnlimitedThrottler = GetUnlimitedThrottler();
        return UnlimitedThrottler;
    }

    void AcquireUserBackendOutTraffic(i64 transmittedBytes) const
    {
        const auto& throttler = GetUserBackendOutThrottler();
        throttler->Acquire(transmittedBytes);
    }

    bool ShouldRejectUponNodeThrottlerOverdraft(EInMemoryMode mode) const
    {
        if (mode == EInMemoryMode::None) {
            return RejectUponThrottlerOverdraft_.load(std::memory_order::relaxed);
        }

        return RejectInMemoryRequestsUponThrottlerOverdraft_.load(std::memory_order::relaxed);
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryClient::NProto, Execute)
    {
        Bootstrap_->GetTabletSnapshotStore()->ValidateUserNotBanned(GetCurrentAuthenticationIdentity().User);

        const auto& requestHeaderExt = context->RequestHeader().GetExtension(NQueryClient::NProto::TReqExecuteExt::req_execute_ext);
        context->AnnotateRequest()
            .With("ExecutionPool", requestHeaderExt.execution_pool());

        TServiceProfilerGuard profilerGuard;

        auto query = FromProto<TConstQueryPtr>(request->query());
        context->AnnotateResponse()
            .With("FragmentId", query->Id);

        auto externalCGInfo = New<TExternalCGInfo>();
        FromProto(&externalCGInfo->Functions, request->external_functions());
        externalCGInfo->NodeDirectory->MergeFrom(request->node_directory());
        FromProto(&externalCGInfo->Sdk, request->sdk());

        auto queryOptions = FromProto<TQueryOptions>(request->options());
        queryOptions.InputRowLimit = request->query().input_row_limit();
        queryOptions.OutputRowLimit = request->query().output_row_limit();

        if (auto singletonsConfig = TSingletonManager::GetDynamicConfig()) {
            auto queryEngineConfig = singletonsConfig->GetSingletonConfig<TQueryEngineDynamicConfig>();
            queryOptions.MaxJitStackFrameSize = queryEngineConfig->MaxJitStackFrameSize;
        }

        // COMPAT(sabdenovch)
        if (!request->query().has_scan_order()) {
            auto* mutableQuery = const_cast<TQuery*>(query.Get());
            mutableQuery->ScanOrder = DeriveLegacyScanOrder(query, queryOptions.AllowUnorderedGroupByWithLimit);
        }

        auto requestFeatureFlags = MostFreshFeatureFlags();

        if (request->has_feature_flags()) {
            FromProto(&requestFeatureFlags, request->feature_flags());
            YT_TLOG_DEBUG("Got request feature flags")
                .With("Flags", ToString(requestFeatureFlags));
        }

        auto memoryChunkProvider = MemoryProvider_->GetOrCreateProvider(
            ToString(queryOptions.ReadSessionId),
            queryOptions.MemoryLimitPerNode,
            MemoryTracker_);

        auto dataSources = FromProto<std::vector<NQueryClient::TDataSource>>(request->data_sources(), memoryChunkProvider);

        auto attachments = std::move(request->Attachments()); // TODO: capture in MemoryTracker_;

        YT_TLOG_DEBUG("Query deserialized")
            .With("FragmentId", query->Id)
            .With("InputRowLimit", queryOptions.InputRowLimit)
            .With("OutputRowLimit", queryOptions.OutputRowLimit)
            .With("RangeExpansionLimit", queryOptions.RangeExpansionLimit)
            .With("MaxSubqueries", queryOptions.MaxSubqueries)
            .With("EnableCodeCache", queryOptions.EnableCodeCache)
            .With("WorkloadDescriptor", queryOptions.WorkloadDescriptor)
            .With("ReadSessionId", queryOptions.ReadSessionId)
            .With("MemoryLimitPerNode", queryOptions.MemoryLimitPerNode)
            .With("RowsetProcessingBatchSize", queryOptions.RowsetProcessingBatchSize)
            .With("WriteRowsetSize", queryOptions.WriteRowsetSize)
            .With("MaxJoinBatchSize", queryOptions.MaxJoinBatchSize)
            .With("DataRangeCount", dataSources.size())
            .With("RandomTabletId", dataSources.begin()->ObjectId)
            .With("StatisticsAggregation", queryOptions.StatisticsAggregation)
            .With("AttachmentCount", attachments.size());

        if (RejectUponThrottlerOverdraft_.load(std::memory_order::relaxed)) {
            TClientChunkReadOptions chunkReadOptions{
                .WorkloadDescriptor = queryOptions.WorkloadDescriptor,
                .ReadSessionId = queryOptions.ReadSessionId
            };

            ThrowUponNodeThrottlerOverdraft(
                context->GetStartTime(),
                context->GetTimeout(),
                chunkReadOptions,
                Bootstrap_);
        }

        Bootstrap_->GetInThrottler(queryOptions.WorkloadDescriptor.Category)->Acquire(
            request->ByteSizeLong());

        // Grab the invoker provided by GetExecuteInvoker.
        auto* invoker = GetCurrentInvoker();

        ExecuteRequestWithRetries<void>(
            Config_->MaxQueryRetries,
            Logger,
            [&] {
                auto codecId = FromProto<ECodec>(request->response_codec());
                // TODO(lukyan): Use memoryChunkProvider in WireProtocolWriter.
                auto writer = CreateWireProtocolRowsetWriter(
                    codecId,
                    Config_->DesiredUncompressedResponseBlockSize,
                    query->GetTableSchema(),
                    false,
                    Logger);

                auto statistics = ExecuteSubquery(
                    Config_,
                    FunctionImplCache_,
                    Bootstrap_,
                    Evaluator_,
                    query,
                    externalCGInfo,
                    dataSources,
                    attachments,
                    writer,
                    memoryChunkProvider,
                    invoker,
                    queryOptions,
                    requestFeatureFlags,
                    profilerGuard);

                statistics.MemoryUsage.Set(
                    memoryChunkProvider->GetMaxAllocated(),
                    queryOptions.StatisticsAggregation);

                YT_TLOG_DEBUG("Query evaluation finished")
                    .With("TotalMemoryUsage", statistics.MemoryUsage.GetTotal());

                auto responseFeatureFlags = MostFreshFeatureFlags();
                ToProto(response->mutable_feature_flags(), responseFeatureFlags);

                response->Attachments() = writer->GetCompressedBlocks();
                ToProto(response->mutable_query_statistics(), statistics);

                AcquireUserBackendOutTraffic(GetAttachmentBytes(response));
                context->Reply();
            });
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryClient::NProto, Multiread)
    {
        Bootstrap_->GetTabletSnapshotStore()->ValidateUserNotBanned(GetCurrentAuthenticationIdentity().User);

        auto requestCodecId = FromProto<NCompression::ECodec>(request->request_codec());
        auto responseCodecId = FromProto<NCompression::ECodec>(request->response_codec());
        auto timestamp = FromProto<TTimestamp>(request->timestamp());
        auto retentionTimestamp = FromProto<TTimestamp>(request->retention_timestamp());

        // TODO(sandello): Extract this out of RPC request.
        TClientChunkReadOptions chunkReadOptions{
            .WorkloadDescriptor = TWorkloadDescriptor(EWorkloadCategory::UserInteractive),
            .ReadSessionId = TReadSessionId::Create(),
            .MultiplexingBand = EMultiplexingBand::Interactive,
            .MemoryUsageTracker = Bootstrap_
                ->GetNodeMemoryUsageTracker()
                ->WithCategory(EMemoryCategory::Lookup),
            .InitialQueryKind = EInitialQueryKind::LookupRows,
        };

        TRetentionConfigPtr retentionConfig;
        if (request->has_retention_config()) {
            retentionConfig = ConvertTo<TRetentionConfigPtr>(TYsonStringBuf(request->retention_config()));
        }

        int tabletCount = request->tablet_ids_size();
        if (tabletCount != request->mount_revisions_size()) {
            THROW_ERROR_EXCEPTION("Wrong number of mount revisions: expected %v, got %v",
                tabletCount,
                request->mount_revisions_size());
        }
        if (tabletCount != request->cell_ids_size()) {
            THROW_ERROR_EXCEPTION("Wrong number of cell ids: expected %v, got %v",
                tabletCount,
                request->cell_ids_size());
        }
        if (tabletCount != std::ssize(request->Attachments())) {
            THROW_ERROR_EXCEPTION("Wrong number of attachments: expected %v, got %v",
                tabletCount,
                std::ssize(request->Attachments()));
        }

        const auto& requestHeaderExt = context->RequestHeader().GetExtension(NQueryClient::NProto::TReqMultireadExt::req_multiread_ext);
        auto inMemoryMode = FromProto<EInMemoryMode>(requestHeaderExt.in_memory_mode());

        auto versionedReadOptions = request->has_versioned_read_options()
            ? FromProto<TVersionedReadOptions>(request->versioned_read_options())
            : TVersionedReadOptions();

        context->AnnotateRequest()
            .With("TabletIds", MakeFormattableView(request->tablet_ids(), [] (auto* builder, const auto& protoTabletId) { FormatValue(builder, FromProto<TTabletId>(protoTabletId), TStringBuf()); }))
            .With("Timestamp", timestamp)
            .With("RetentionTimestamp", retentionTimestamp)
            .With("RequestCodec", requestCodecId)
            .With("ResponseCodec", responseCodecId)
            .With("ReadSessionId", chunkReadOptions.ReadSessionId)
            .With("InMemoryMode", inMemoryMode)
            .With("RetentionConfig", retentionConfig)
            .With("VersionedReadMode", versionedReadOptions.ReadMode);

        auto* requestCodec = NCompression::GetCodec(requestCodecId);
        auto* responseCodec = NCompression::GetCodec(responseCodecId);

        std::optional<bool> useLookupCache;
        if (request->has_use_lookup_cache()) {
            useLookupCache = request->use_lookup_cache();
        }

        if (ShouldRejectUponNodeThrottlerOverdraft(inMemoryMode)) {
            ThrowUponNodeThrottlerOverdraft(
                context->GetStartTime(),
                context->GetTimeout(),
                chunkReadOptions,
                Bootstrap_);
        }

        Bootstrap_->GetInThrottler(EWorkloadCategory::UserInteractive)->Acquire(
            request->ByteSizeLong());

        const auto& snapshotStore = Bootstrap_->GetTabletSnapshotStore();
        std::vector<TError> servantNotActiveErrors;
        for (int index = 0; index < tabletCount; ++index) {
            auto tabletId = FromProto<TTabletId>(request->tablet_ids(index));
            auto cellId = FromProto<TCellId>(request->cell_ids(index));
            auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revisions(index));
            auto snapshot = snapshotStore->GetTabletSnapshotOrThrow(tabletId, cellId, mountRevision);
            if (auto error = snapshot->ValidateServantIsActive(Bootstrap_->GetClient()->GetNativeConnection()->GetCellDirectory());
                !error.IsOK())
            {
                servantNotActiveErrors.push_back(std::move(error));
            }
        }

        if (!servantNotActiveErrors.empty()) {
            if (servantNotActiveErrors.size() == 1) {
                servantNotActiveErrors[0].ThrowOnError();
            } else {
                THROW_ERROR_EXCEPTION("Some tablet servants are not active")
                    .With(servantNotActiveErrors);
            }
        }

        auto lookupSession = CreateLookupSession(
            inMemoryMode,
            tabletCount,
            responseCodec,
            Config_->MaxQueryRetries,
            Config_->MaxSubqueries,
            TReadTimestampRange{
                .Timestamp = timestamp,
                .RetentionTimestamp = retentionTimestamp,
            },
            useLookupCache,
            std::move(chunkReadOptions),
            std::move(retentionConfig),
            request->enable_partial_result(),
            std::move(versionedReadOptions),
            Bootstrap_->GetTabletSnapshotStore(),
            GetCurrentProfilingUser(),
            GetCurrentInvoker());

        for (int index = 0; index < tabletCount; ++index) {
            auto tabletId = FromProto<TTabletId>(request->tablet_ids(index));
            auto cellId = FromProto<TCellId>(request->cell_ids(index));
            auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revisions(index));

            // TODO(akozhikhov): Consider compressing/decompressing all requests' data at once.
            auto requestData = requestCodec->Decompress(request->Attachments()[index]);
            lookupSession->AddTabletRequest(
                tabletId,
                cellId,
                mountRevision,
                std::move(requestData));
        }

        auto future = lookupSession->Run();

        if (auto maybeResult = future.AsUnique().TryGet()) {
            auto results = std::move(maybeResult->ValueOrThrow());
            YT_VERIFY(std::ssize(results) == tabletCount);
            response->Attachments() = std::move(results);
            AcquireUserBackendOutTraffic(GetAttachmentBytes(response));
            context->Reply();
        } else {
            auto throttler = GetUserBackendOutThrottler();
            auto replyFuture = future.AsUnique().Apply(BIND(
                [
                    =,
                    context = context,
                    throttler = std::move(throttler)
                ] (std::vector<TSharedRef>&& results) {
                    YT_VERIFY(std::ssize(results) == tabletCount);
                    response->Attachments() = std::move(results);
                    throttler->Acquire(GetAttachmentBytes(response));
                }));

            // NB: Dispatch cancelation (e.g. due to RPC timeout) from DelayedExecutor to the lookup invoker.
            context->ReplyFrom(
                replyFuture,
                BIND([replyFuture] (const TError& error) {
                    replyFuture.Cancel(error);
                })
                    .Via(GetCurrentInvoker()));
        }
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryClient::NProto, PullRows)
    {
        auto upstreamReplicaId = FromProto<TReplicaId>(request->upstream_replica_id());
        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto cellId = FromProto<TTabletCellId>(request->cell_id());
        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        auto responseCodecId = FromProto<NCompression::ECodec>(request->response_codec());
        auto progress = FromProto<NChaosClient::TReplicationProgress>(request->start_replication_progress());
        auto startReplicationRowIndex = request->has_start_replication_row_index()
            ? std::make_optional(request->start_replication_row_index())
            : std::nullopt;
        auto upperTimestamp = FromProto<NTransactionClient::TTimestamp>(request->upper_timestamp());
        auto maxDataWeight = request->has_max_data_weight()
            ? request->max_data_weight()
            : std::numeric_limits<i64>::max();
        auto requestTimeout = context->GetTimeout()
            .value_or(Bootstrap_->GetConnection()->GetConfig()->DefaultPullRowsTimeout);
        TTabletId pullerTabletId;
        if (request->has_puller_tablet_id()) {
            pullerTabletId = FromProto<TTabletId>(request->puller_tablet_id());
        }
        auto maxAllowedCommitInstant = request->has_max_allowed_commit_instant()
            ? FromProto<TInstant>(request->max_allowed_commit_instant())
            : TInstant::Max();

        // TODO(savrus): Extract this out of RPC request.
        TClientChunkReadOptions chunkReadOptions{
            .WorkloadDescriptor = TWorkloadDescriptor(EWorkloadCategory::SystemTabletReplication),
            .ReadSessionId = TReadSessionId::Create(),
            .InitialQueryKind = EInitialQueryKind::PullRows,
        };

        TRowBatchReadOptions rowBatchReadOptions{
            .MaxRowsPerRead = request->max_rows_per_read(),
        };

        context->AnnotateRequest()
            .With("TabletId", tabletId)
            .With("StartReplicationRowIndex", startReplicationRowIndex)
            .With("Progress", progress)
            .With("UpperTimestamp", upperTimestamp)
            .With("ResponseCodec", responseCodecId)
            .With("ReadSessionId", chunkReadOptions.ReadSessionId)
            .With("RequestTimeout", requestTimeout)
            .WithFormat("PullerTabletId", "%v)", pullerTabletId);

        auto requestDeadLine = (requestTimeout - Config_->PullRowsTimeoutSlack).ToDeadLine();

        auto* responseCodec = NCompression::GetCodec(responseCodecId);

        TServiceProfilerGuard profilerGuard;
        const auto& identity = NRpc::GetCurrentAuthenticationIdentity();
        auto currentProfilingUser = GetProfilingUser(identity);

        const auto& snapshotStore = Bootstrap_->GetTabletSnapshotStore();

        ExecuteRequestWithRetries<void>(
            Config_->MaxQueryRetries,
            Logger,
            [&] {
                auto tabletSnapshot = snapshotStore->GetTabletSnapshotOrThrow(tabletId, cellId, mountRevision);

                SetErrorManagerContext(tabletSnapshot);

                if (auto* traceContext = TryGetCurrentTraceContext()) {
                    PackBaggageFromTabletSnapshot(traceContext, ETabletIOCategory::PullRows, tabletSnapshot);
                }

                if (tabletSnapshot->UpstreamReplicaId != upstreamReplicaId) {
                    THROW_ERROR_EXCEPTION(
                        NTabletClient::EErrorCode::UpstreamReplicaMismatch,
                        "Mismatched upstream replica: expected %v, got %v",
                        tabletSnapshot->UpstreamReplicaId,
                        upstreamReplicaId);
                }

                // NB: We rely on replication progress here instead of barrier timestamp since barrier timestamp could correspond to another era,
                // e.g. consider sync -> async change when replication progress is still in sync period and barrier is already in async.
                auto replicationProgress = tabletSnapshot->TabletRuntimeData->ReplicationProgress.Acquire();
                if (!replicationProgress) {
                    THROW_ERROR_EXCEPTION(
                        "Cannot pull rows from tablet %v: replication progress is missing",
                        tabletId);
                }

                if (upperTimestamp && !IsReplicationProgressGreaterOrEqual(*replicationProgress, upperTimestamp)) {
                    upperTimestamp = NullTimestamp;
                }

                YT_TLOG_DEBUG("Trying to get replication log batch for pull rows")
                    .With("ReplicationProgress", static_cast<NChaosClient::TReplicationProgress>(*replicationProgress))
                    .With("UpperTimestamp", upperTimestamp);

                auto* serviceCounters = tabletSnapshot->TableProfiler->GetQueryServiceCounters(currentProfilingUser);
                profilerGuard.Start(serviceCounters->PullRows);

                if (pullerTabletId) {
                    tabletSnapshot->TabletChaosData->PullerReplicaCache.Acquire()->OnPull(pullerTabletId);
                }

                snapshotStore->ValidateTabletAccess(tabletSnapshot, AsyncLastCommittedTimestamp);
                tabletSnapshot->ValidateMountRevision(mountRevision);

                auto logParser = CreateReplicationLogParser(
                    tabletSnapshot->TableSchema,
                    tabletSnapshot->PhysicalSchema,
                    tabletSnapshot->Settings.MountConfig,
                    EWorkloadCategory::SystemTabletReplication,
                    Logger);
                auto writer = CreateWireProtocolWriter();

                TReplicationLogBatchDescriptor result;

                std::optional<i64> endReplicationRowIndex;

                auto trimmedRowCount = tabletSnapshot->TabletRuntimeData->TrimmedRowCount.load();
                auto totalRowCount = tabletSnapshot->TabletRuntimeData->TotalRowCount.load();

                YT_TLOG_DEBUG("Reading replication log")
                    .With("TrimmedRowCount", trimmedRowCount)
                    .With("TotalRowCount", totalRowCount);

                if (startReplicationRowIndex && *startReplicationRowIndex < trimmedRowCount) {
                    YT_TLOG_DEBUG("Start row index is outdated, ignoring")
                        .With("TrimmedRowCount", trimmedRowCount)
                        .With("StartReplicationRowIndex", *startReplicationRowIndex);

                    startReplicationRowIndex = std::nullopt;
                }

                auto startRowIndex = logParser->ComputeStartRowIndex(
                    tabletSnapshot,
                    GetReplicationProgressMinTimestamp(progress),
                    chunkReadOptions,
                    startReplicationRowIndex);

                auto* counters = tabletSnapshot->TableProfiler->GetPullRowsCounters(currentProfilingUser);

                if (startRowIndex) {
                    result = ReadReplicationBatch(
                        tabletSnapshot,
                        chunkReadOptions,
                        rowBatchReadOptions,
                        progress,
                        logParser,
                        CreateReservingMemoryUsageTracker(
                            PullRowsMemoryTracker_,
                            counters->MemoryUsage),
                        Logger,
                        *startRowIndex,
                        upperTimestamp,
                        maxDataWeight,
                        Config_->PullRowsReadDataWeightLimit,
                        maxAllowedCommitInstant,
                        requestDeadLine,
                        writer.get());

                    endReplicationRowIndex = result.EndReplicationRowIndex;
                } else if (startReplicationRowIndex) {
                    endReplicationRowIndex = startReplicationRowIndex;
                }

                auto replicationProgressMinTimestamp = GetReplicationProgressMinTimestamp(*replicationProgress);
                YT_TLOG_DEBUG("Read replication batch")
                    .With("LastTimestamp", result.MaxTimestamp)
                    .With("ReadAllRows", result.ReadAllRows)
                    .With("UpperTimestamp", upperTimestamp)
                    .With("ProgressMinTimestamp", replicationProgressMinTimestamp);

                if (result.ReadAllRows) {
                    if (upperTimestamp) {
                        result.MaxTimestamp = upperTimestamp;
                    }

                    result.MaxTimestamp = std::max(result.MaxTimestamp, replicationProgressMinTimestamp);
                }

                auto endProgress = AdvanceReplicationProgress(progress, result.MaxTimestamp);

                // TODO(savrus, akozhikhov): Use Finally here to track failed requests.
                counters->DataWeight.Increment(result.ResponseDataWeight);
                counters->RowCount.Increment(result.ResponseRowCount);
                counters->WastedRowCount.Increment(result.ReadRowCount - result.ResponseRowCount);
                counters->ChunkReaderStatisticsCounters.Increment(
                    chunkReadOptions.ChunkReaderStatistics,
                    /*failed*/ false);

                response->set_row_count(result.ResponseRowCount);
                response->set_data_weight(result.ResponseDataWeight);
                if (endReplicationRowIndex) {
                    response->set_end_replication_row_index(*endReplicationRowIndex);
                }

                ToProto(response->mutable_end_replication_progress(), endProgress);
                response->Attachments().push_back(responseCodec->Compress(writer->Finish()));
                AcquireUserBackendOutTraffic(GetAttachmentBytes(response));

                context->AnnotateResponse()
                    .With("RowCount", result.ResponseRowCount)
                    .With("DataWeight", result.ResponseDataWeight)
                    .With("ProcessedRowCount", result.ReadRowCount)
                    .With("EndRowIndex", endReplicationRowIndex)
                    .With("Progress", endProgress);
                context->Reply();
            });
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryClient::NProto, GetTabletInfo)
    {
        context->AnnotateRequest()
            .With("TabletIds", MakeFormattableView(request->tablet_ids(), [] (auto* builder, const auto& protoTabletId) { FormatValue(builder, FromProto<TTabletId>(protoTabletId), TStringBuf()); }))
            .With("RequestErrors", request->request_errors());

        const auto& snapshotStore = Bootstrap_->GetTabletSnapshotStore();

        int tabletCount = request->tablet_ids_size();
        if (tabletCount != request->cell_ids_size()) {
            THROW_ERROR_EXCEPTION("Wrong number of cell ids: expected %v, got %v",
                tabletCount,
                request->cell_ids_size());
        }

        for (int index = 0; index < tabletCount; ++index) {
            auto tabletId = FromProto<TTabletId>(request->tablet_ids(index));
            auto cellId = FromProto<TCellId>(request->cell_ids(index));

            auto tabletSnapshot = snapshotStore->GetLatestTabletSnapshotOrThrow(tabletId, cellId);

            SetErrorManagerContext(tabletSnapshot);

            auto* protoTabletInfo = response->add_tablets();
            ToProto(protoTabletInfo->mutable_tablet_id(), tabletId);
            // NB: Read barrier timestamp first to ensure a certain degree of consistency with TotalRowCount.
            protoTabletInfo->set_barrier_timestamp(ToProto(tabletSnapshot->TabletCellRuntimeData->BarrierTimestamp.load()));
            protoTabletInfo->set_total_row_count(tabletSnapshot->TabletRuntimeData->TotalRowCount.load());
            protoTabletInfo->set_trimmed_row_count(tabletSnapshot->TabletRuntimeData->TrimmedRowCount.load());
            YT_OPTIONAL_SET_PROTO(protoTabletInfo, flushed_row_count, GetFlushedRowCount(tabletSnapshot));
            protoTabletInfo->set_delayed_lockless_row_count(tabletSnapshot->TabletRuntimeData->DelayedLocklessRowCount.load());
            protoTabletInfo->set_last_write_timestamp(ToProto(tabletSnapshot->TabletRuntimeData->LastWriteTimestamp.load()));

            if (request->request_errors()) {
                tabletSnapshot->TabletRuntimeData->Errors.ForEachError([&] (const TError& error) {
                    if (!error.IsOK()) {
                        auto* protoError = protoTabletInfo->add_tablet_errors();
                        ToProto(protoError, error);
                        TabletErrorCountCounter_.Increment(1);
                        TabletErrorSizeCounter_.Increment(protoError->ByteSize());
                    }
                });
            }

            for (const auto& [replicaId, replicaSnapshot] : tabletSnapshot->Replicas) {
                auto lastReplicationTimestamp = replicaSnapshot->RuntimeData->LastReplicationTimestamp.load();
                if (lastReplicationTimestamp == NullTimestamp) {
                    lastReplicationTimestamp = replicaSnapshot->RuntimeData->CurrentReplicationTimestamp.load();
                }

                auto* protoReplicaInfo = protoTabletInfo->add_replicas();
                ToProto(protoReplicaInfo->mutable_replica_id(), replicaId);
                protoReplicaInfo->set_last_replication_timestamp(ToProto(lastReplicationTimestamp));
                protoReplicaInfo->set_mode(ToProto(replicaSnapshot->RuntimeData->Mode.load()));
                protoReplicaInfo->set_current_replication_row_index(replicaSnapshot->RuntimeData->CurrentReplicationRowIndex.load());
                protoReplicaInfo->set_committed_replication_row_index(replicaSnapshot->RuntimeData->CommittedReplicationRowIndex.load());
                protoReplicaInfo->set_status(ToProto(replicaSnapshot->RuntimeData->Status.load()));

                if (request->request_errors()) {
                    if (auto error = replicaSnapshot->RuntimeData->Error.Load(); !error.IsOK()) {
                        auto* protoError = protoReplicaInfo->mutable_replication_error();
                        ToProto(protoError, error);
                        TabletErrorCountCounter_.Increment(1);
                        TabletErrorSizeCounter_.Increment(protoError->ByteSize());
                    }
                }
            }
        }
        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryClient::NProto, ReadDynamicStore)
    {
        auto storeId = FromProto<TDynamicStoreId>(request->store_id());
        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto cellId = FromProto<TCellId>(request->cell_id());
        auto readSessionId = FromProto<TReadSessionId>(request->read_session_id());
        auto timestamp = FromProto<NTransactionClient::TTimestamp>(request->timestamp());

        context->AnnotateRequest()
            .With("StoreId", storeId)
            .With("TabletId", tabletId)
            .With("CellId", cellId)
            .With("ReadSessionId", readSessionId)
            .With("Timestamp", timestamp);

        const auto& snapshotStore = Bootstrap_->GetTabletSnapshotStore();
        auto tabletSnapshot = snapshotStore->GetLatestTabletSnapshotOrThrow(tabletId, cellId);

        SetErrorManagerContext(tabletSnapshot);

        if (auto* traceContext = TryGetCurrentTraceContext()) {
            PackBaggageFromTabletSnapshot(traceContext, ETabletIOCategory::ReadDynamicStore, tabletSnapshot);
        }

        if (tabletSnapshot->IsPreallocatedDynamicStoreId(storeId)) {
            YT_TLOG_DEBUG("Dynamic store is not created yet, sending nothing")
                .With("TabletId", tabletId)
                .With("StoreId", storeId)
                .With("ReadSessionId", readSessionId)
                .With("RequestId", context->GetRequestId());
            HandleInputStreamingRequest(
                context,
                [] { return TSharedRef(); });
            return;
        }

        auto* profilingCounters = tabletSnapshot->TableProfiler->GetRemoteDynamicStoreReadCounters(GetCurrentProfilingUser());

        TWallTimer wallTimer;
        i64 sessionRowCount = 0;
        i64 sessionDataWeight = 0;

        auto dynamicStore = tabletSnapshot->GetDynamicStoreOrThrow(storeId);

        bool sorted = tabletSnapshot->PhysicalSchema->IsSorted();

        TColumnFilter columnFilter;
        if (request->has_column_filter()) {
            columnFilter = TColumnFilter(FromProto<TColumnFilter::TIndexes>(request->column_filter().indexes()));
            // Two extra columns are tablet_index and row_index.
            ValidateColumnFilter(columnFilter, tabletSnapshot->PhysicalSchema->GetColumnCount() + (sorted ? 0 : 2));
            ValidateColumnFilterContainsAllKeyColumns(columnFilter, *tabletSnapshot->PhysicalSchema);
        }

        auto bandwidthThrottler = Bootstrap_->GetOutThrottler(EWorkloadCategory::UserDynamicStoreRead);

        if (sorted) {
            auto lowerBound = request->has_lower_bound()
                ? FromProto<TLegacyOwningKey>(request->lower_bound())
                : MinKey();
            auto upperBound = request->has_upper_bound()
                ? FromProto<TLegacyOwningKey>(request->upper_bound())
                : MaxKey();

            // NB: Options and throttler are not used by the reader.
            auto reader = dynamicStore->AsSorted()->CreateReader(
                tabletSnapshot,
                MakeSingletonRowRange(lowerBound, upperBound),
                timestamp,
                /*produceAllVersions*/ false,
                columnFilter,
                /*chunkReadOptions*/ {},
                /*workloadCategory*/ {});
            WaitFor(reader->Open())
                .ThrowOnError();

            TRowBatchReadOptions options{
                .MaxRowsPerRead = request->has_max_rows_per_read()
                    ? request->max_rows_per_read()
                    : MaxRowsPerRemoteDynamicStoreRead
            };

            YT_TLOG_DEBUG("Started serving remote dynamic store read request")
                .With("TabletId", tabletId)
                .With("StoreId", storeId)
                .With("Timestamp", timestamp)
                .With("ReadSessionId", readSessionId)
                .With("LowerBound", lowerBound)
                .With("UpperBound", upperBound)
                .With("ColumnFilter", columnFilter)
                .With("RequestId", context->GetRequestId());

            HandleInputStreamingRequest(context, [&] {
                TFiberWallTimer timer;
                i64 rowCount = 0;
                i64 dataWeight = 0;
                auto finallyGuard = Finally([&] {
                    profilingCounters->RowCount.Increment(rowCount);
                    profilingCounters->DataWeight.Increment(dataWeight);
                    profilingCounters->CpuTime.Add(timer.GetElapsedTime());

                    sessionRowCount += rowCount;
                    sessionDataWeight += dataWeight;
                });

                // NB: Dynamic store reader is non-blocking in the sense of ready event.
                // However, waiting on blocked row may occur. See YT-12492.
                auto batch = ReadRowBatch(reader, options);
                if (!batch) {
                    return TSharedRef{};
                }
                rowCount += batch->GetRowCount();

                if (request->has_failure_probability() && RandomNumber<double>() < request->failure_probability()) {
                    THROW_ERROR_EXCEPTION("Request failed for the sake of testing");
                }

                auto writer = CreateWireProtocolWriter();
                writer->WriteVersionedRowset(batch->MaterializeRows());
                auto data = writer->Finish();

                struct TReadDynamicStoreTag { };
                auto mergedRef = MergeRefsToRef<TReadDynamicStoreTag>(data);
                mergedRef = TrackMemory(
                    Bootstrap_->GetNodeMemoryUsageTracker(),
                    EMemoryCategory::ReadDynamicStore,
                    std::move(mergedRef));
                dataWeight += mergedRef.size();

                auto throttleResult = WaitFor(bandwidthThrottler->Throttle(mergedRef.size()));
                THROW_ERROR_EXCEPTION_IF_FAILED(throttleResult, "Failed to throttle out bandwidth in dynamic store reader");

                return mergedRef;
            });
        } else {
            i64 startRowIndex = request->has_start_row_index()
                ? request->start_row_index()
                : 0;
            i64 endRowIndex = request->has_end_row_index()
                ? request->end_row_index()
                : std::numeric_limits<i64>::max();

            // NB: Options and throttler are not used by the reader.
            auto reader = dynamicStore->AsOrdered()->CreateReader(
                tabletSnapshot,
                /*tabletIndex*/ -1, // fake
                startRowIndex,
                endRowIndex,
                timestamp,
                columnFilter,
                /*chunkReadOptions*/ {},
                /*workloadCategory*/ {});

            YT_TLOG_DEBUG("Started serving remote dynamic store read request")
                .With("TabletId", tabletId)
                .With("StoreId", storeId)
                .With("ReadSessionId", readSessionId)
                .With("StartRowIndex", startRowIndex)
                .With("EndRowIndex", endRowIndex)
                .With("ColumnFilter", columnFilter)
                .With("RequestId", context->GetRequestId());

            bool sendOffset = true;

            TRowBatchReadOptions readOptions{
                .MaxRowsPerRead = request->has_max_rows_per_read()
                    ? request->max_rows_per_read()
                    : MaxRowsPerRemoteDynamicStoreRead
            };

            HandleInputStreamingRequest(context, [&] {
                TFiberWallTimer timer;
                i64 rowCount = 0;
                i64 dataWeight = 0;
                auto finallyGuard = Finally([&] {
                    profilingCounters->RowCount.Increment(rowCount);
                    profilingCounters->DataWeight.Increment(dataWeight);
                    profilingCounters->CpuTime.Add(timer.GetElapsedTime());

                    sessionRowCount += rowCount;
                    sessionDataWeight += dataWeight;
                });

                auto batch = ReadRowBatch(reader, readOptions);
                if (!batch) {
                    return TSharedRef{};
                }
                rowCount += batch->GetRowCount();

                if (request->has_failure_probability() && RandomNumber<double>() < request->failure_probability()) {
                    THROW_ERROR_EXCEPTION("Request failed for the sake of testing");
                }

                auto writer = CreateWireProtocolWriter();

                if (sendOffset) {
                    sendOffset = false;

                    i64 offset = std::max(
                        dynamicStore->AsOrdered()->GetStartingRowIndex(),
                        startRowIndex);
                    writer->WriteInt64(offset);
                }

                writer->WriteUnversionedRowset(batch->MaterializeRows());
                auto data = writer->Finish();

                struct TReadDynamicStoreTag { };
                auto mergedRef = MergeRefsToRef<TReadDynamicStoreTag>(data);
                mergedRef = TrackMemory(
                    Bootstrap_->GetNodeMemoryUsageTracker(),
                    EMemoryCategory::ReadDynamicStore,
                    std::move(mergedRef));
                dataWeight += mergedRef.size();

                auto throttleResult = WaitFor(bandwidthThrottler->Throttle(mergedRef.size()));
                THROW_ERROR_EXCEPTION_IF_FAILED(throttleResult, "Failed to throttle out bandwidth in dynamic store reader");

                return mergedRef;
            });
        }

        profilingCounters->SessionRowCount.Record(sessionRowCount);
        profilingCounters->SessionDataWeight.Record(sessionDataWeight);
        profilingCounters->SessionWallTime.Record(wallTimer.GetElapsedTime());
    }

    void BuildChunkSpec(
        const IChunkStorePtr& chunk,
        TLegacyReadLimit lowerLimit,
        TLegacyReadLimit upperLimit,
        bool fetchAllMetaExtensions,
        const THashSet<int>& extensionTags,
        NChunkClient::NProto::TChunkSpec* chunkSpec)
    {
        const auto& chunkMeta = chunk->GetChunkMeta();
        const auto& miscExt = GetProtoExtension<TMiscExt>(chunkMeta.extensions());

        ToProto(chunkSpec->mutable_chunk_id(), chunk->GetChunkId());

        // Adjust read ranges.
        if (chunk->IsSorted()) {
            auto sortedStore = chunk->AsSorted();

            if (sortedStore->HasNontrivialReadRange()) {
                // Adjust ranges for chunk views.
                lowerLimit.MergeLowerLegacyKey(sortedStore->GetMinKey());
                lowerLimit.MergeUpperLegacyKey(sortedStore->GetUpperBoundKey());
            } else {
                // Drop redundant ranges for chunks.
                if (lowerLimit.HasLegacyKey() && lowerLimit.GetLegacyKey() <= sortedStore->GetMinKey()) {
                    lowerLimit.SetLegacyKey({});
                }
                if (upperLimit.HasLegacyKey() && upperLimit.GetLegacyKey() >= sortedStore->GetUpperBoundKey()) {
                    upperLimit.SetLegacyKey({});
                }
            }
        }

        if (!lowerLimit.IsTrivial()) {
            ToProto(chunkSpec->mutable_lower_limit(), lowerLimit);
        }
        if (!upperLimit.IsTrivial()) {
            ToProto(chunkSpec->mutable_upper_limit(), upperLimit);
        }

        auto localNodeId = Bootstrap_->GetNodeId();
        auto replicas = chunk->GetReplicas(localNodeId);
        ToProto(chunkSpec->mutable_replicas(), replicas);

        chunkSpec->set_erasure_codec(miscExt.erasure_codec());
        chunkSpec->set_striped_erasure(miscExt.striped_erasure());

        chunkSpec->set_row_count_override(miscExt.row_count());
        chunkSpec->set_data_weight_override(miscExt.data_weight());
        chunkSpec->set_compressed_data_size_override(miscExt.compressed_data_size());
        chunkSpec->set_uncompressed_data_size_override(miscExt.uncompressed_data_size());

        *chunkSpec->mutable_chunk_meta() = chunkMeta;
        if (!fetchAllMetaExtensions) {
            FilterProtoExtensions(
                chunkSpec->mutable_chunk_meta()->mutable_extensions(),
                chunkMeta.extensions(),
                extensionTags);
        }

        if (auto overrideTimestamp = chunk->GetOverrideTimestamp()) {
            chunkSpec->set_override_timestamp(ToProto(overrideTimestamp));
        }
    }

    void BuildDynamicStoreSpec(
        const IDynamicStorePtr& dynamicStore,
        TTabletId tabletId,
        const TLegacyReadLimit& lowerLimit,
        const TLegacyReadLimit& upperLimit,
        NChunkClient::NProto::TChunkSpec* chunkSpec)
    {
        ToProto(chunkSpec->mutable_chunk_id(), dynamicStore->GetId());
        ToProto(chunkSpec->mutable_tablet_id(), tabletId);

        chunkSpec->set_row_count_override(dynamicStore->GetRowCount());
        // For dynamic stores it is more or less the same.
        chunkSpec->set_data_weight_override(dynamicStore->GetUncompressedDataSize());
        chunkSpec->set_compressed_data_size_override(dynamicStore->GetCompressedDataSize());
        chunkSpec->set_uncompressed_data_size_override(dynamicStore->GetUncompressedDataSize());

        auto localNodeId = Bootstrap_->GetNodeId();
        TChunkReplicaWithMedium replica(localNodeId, GenericChunkReplicaIndex, GenericMediumIndex);
        chunkSpec->add_replicas(ToProto(replica));

        if (!lowerLimit.IsTrivial()) {
            ToProto(chunkSpec->mutable_lower_limit(), lowerLimit);
        }
        if (!upperLimit.IsTrivial()) {
            ToProto(chunkSpec->mutable_upper_limit(), upperLimit);
        }
    }

    static std::vector<TSharedRef> GatherSamples(
        const NTabletNode::TTabletSnapshotPtr& tabletSnapshot,
        const TLegacyOwningKey& lowerBound,
        const TLegacyOwningKey& upperBound,
        i64 dataSizeBetweenSamples)
    {
        std::vector<TLegacyKey> keys;
        i64 cumulativeSize = 0;
        i64 nextSampleExpectedPosition = dataSizeBetweenSamples;

        auto tryEmitSample = [&] (const TLegacyKey& key, i64 span) {
            if (cumulativeSize >= nextSampleExpectedPosition) {
                keys.push_back(key);
                nextSampleExpectedPosition += dataSizeBetweenSamples;
            } else {
                i64 thisSamplePosition = cumulativeSize;
                i64 nextSamplePosition = cumulativeSize + span;
                if (nextSamplePosition > dataSizeBetweenSamples &&
                    (nextSamplePosition - nextSampleExpectedPosition) >
                        (nextSampleExpectedPosition - thisSamplePosition))
                {
                    keys.push_back(key);
                    nextSampleExpectedPosition += dataSizeBetweenSamples;
                }
            }
            cumulativeSize += span;
        };

        for (const auto& partition : tabletSnapshot->PartitionList) {
            if (partition->PivotKey >= upperBound) {
                break;
            }
            if (partition->NextPivotKey <= lowerBound) {
                continue;
            }

            const auto& samples = partition->SampleKeys->Keys;

            i64 partitionDataSize = 0;
            for (const auto& store : partition->Stores) {
                partitionDataSize += store->GetCompressedDataSize();
            }
            i64 span = partitionDataSize / (samples.size() + 1);

            if (partition->PivotKey >= lowerBound && partition->PivotKey < upperBound) {
                tryEmitSample(partition->PivotKey, span);
            }

            const auto* firstIt = std::lower_bound(samples.begin(), samples.end(), lowerBound);
            const auto* lastIt = std::lower_bound(samples.begin(), samples.end(), upperBound);
            while (firstIt < lastIt) {
                tryEmitSample(*firstIt++, span);
            }
        }

        auto writer = CreateWireProtocolWriter();
        writer->WriteUnversionedRowset(keys);
        return writer->Finish();
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryClient::NProto, FetchTabletStores)
    {
        context->AnnotateRequest()
            .With("Subrequests", MakeFormattableView(request->subrequests(), [] (auto* builder, const auto& subrequest) { builder->AppendFormat("{TabletId: %v, TableIndex: %v}", FromProto<TTabletId>(subrequest.tablet_id()), subrequest.table_index()); }));

        const auto& snapshotStore = Bootstrap_->GetTabletSnapshotStore();

        auto extensionTags = FromProto<THashSet<int>>(request->extension_tags());

        for (const auto& subrequest : request->subrequests()) {
            auto* subresponse = response->add_subresponses();

            auto tabletId = FromProto<TTabletId>(subrequest.tablet_id());
            auto cellId = FromProto<TCellId>(subrequest.cell_id());
            int tableIndex = subrequest.table_index();

            try {
                NTabletNode::TTabletSnapshotPtr tabletSnapshot;
                try {
                    tabletSnapshot = subrequest.has_mount_revision()
                        ? snapshotStore->GetTabletSnapshotOrThrow(tabletId, cellId, FromProto<NHydra::TRevision>(subrequest.mount_revision()))
                        : snapshotStore->GetLatestTabletSnapshotOrThrow(tabletId, cellId);
                    snapshotStore->ValidateTabletAccess(tabletSnapshot, SyncLastCommittedTimestamp);
                    snapshotStore->ValidateBundleNotBanned(tabletSnapshot);
                    snapshotStore->ValidateUserNotBanned(GetCurrentAuthenticationIdentity().User);
                } catch (const std::exception& ex) {
                    subresponse->set_tablet_missing(true);
                    ToProto(subresponse->mutable_error(), TError(ex));
                    continue;
                }

                SetErrorManagerContext(tabletSnapshot);

                if (!tabletSnapshot->PhysicalSchema->IsSorted()) {
                    THROW_ERROR_EXCEPTION("Fetching tablet stores for ordered tablets is not implemented");
                }

                auto validateReadLimit = [] (const TLegacyReadLimit& readLimit) {
                    if (readLimit.HasOffset()) {
                        THROW_ERROR_EXCEPTION("Cannot specify offset limit for fetching tablet stores");
                    }
                    if (readLimit.HasRowIndex()) {
                        THROW_ERROR_EXCEPTION("Cannot specify row index limit for fetching tablet stores");
                    }
                    if (readLimit.HasTabletIndex()) {
                        THROW_ERROR_EXCEPTION("Cannot specify tablet index limit for fetching tablet stores");
                    }
                    if (readLimit.HasChunkIndex()) {
                        THROW_ERROR_EXCEPTION("Cannot specify chunk index limit for fetching tablet stores");
                    }
                };

                for (int rangeIndex = 0; rangeIndex < subrequest.ranges_size(); ++rangeIndex) {
                    const auto& protoRange = subrequest.ranges(rangeIndex);
                    auto range = FromProto<TLegacyReadRange>(protoRange);
                    validateReadLimit(range.LowerLimit());
                    validateReadLimit(range.UpperLimit());

                    if (subrequest.fetch_samples()) {
                        response->Attachments().emplace_back();
                    }

                    const auto& rangeLowerBound = range.LowerLimit().HasLegacyKey()
                        ? range.LowerLimit().GetLegacyKey()
                        : MinKey();
                    const auto& rangeUpperBound = range.UpperLimit().HasLegacyKey()
                        ? range.UpperLimit().GetLegacyKey()
                        : MaxKey();

                    const auto& lowerBound = ChooseMaxKey(rangeLowerBound, tabletSnapshot->PivotKey);
                    const auto& upperBound = ChooseMinKey(rangeUpperBound, tabletSnapshot->NextPivotKey);

                    if (lowerBound >= upperBound) {
                        continue;
                    }

                    TLegacyReadLimit inducedLowerBound;
                    TLegacyReadLimit inducedUpperBound;
                    if (lowerBound != MinKey()) {
                        inducedLowerBound.SetLegacyKey(lowerBound);
                    }
                    if (upperBound != MaxKey()) {
                        inducedUpperBound.SetLegacyKey(upperBound);
                    }

                    auto addStore = [&] (const IStorePtr& store) {
                        switch (store->GetType()) {
                            case EStoreType::SortedChunk: {
                                auto sortedStore = store->AsSorted();
                                if (sortedStore->GetMinKey() >= upperBound || sortedStore->GetUpperBoundKey() <= lowerBound) {
                                    return;
                                }

                                BuildChunkSpec(
                                    store->AsChunk(),
                                    inducedLowerBound,
                                    inducedUpperBound,
                                    request->fetch_all_meta_extensions(),
                                    extensionTags,
                                    subresponse->add_stores());

                                break;
                            }

                            case EStoreType::SortedDynamic:
                                if (tabletSnapshot->Settings.MountConfig->EnableDynamicStoreRead &&
                                    !request->omit_dynamic_stores())
                                {
                                    BuildDynamicStoreSpec(
                                        store->AsDynamic(),
                                        tabletId,
                                        inducedLowerBound,
                                        inducedUpperBound,
                                        subresponse->add_stores());
                                } else {
                                    return;
                                }

                                break;

                            default:
                                THROW_ERROR_EXCEPTION("Unexpected store type %Qlv",
                                    store->GetType());
                        }

                        auto* spec = subresponse->mutable_stores(subresponse->stores_size() - 1);
                        spec->set_range_index(subrequest.range_indices(rangeIndex));
                        spec->set_table_index(tableIndex);
                    };

                    for (const auto& store : tabletSnapshot->Eden->Stores) {
                        addStore(store);
                    }

                    {
                        const auto& partitions = tabletSnapshot->PartitionList;

                        const auto* firstIt = std::lower_bound(
                            partitions.begin(),
                            partitions.end(),
                            lowerBound,
                            [&] (const TPartitionSnapshotPtr& lhs, TLegacyKey rhs) {
                                return lhs->NextPivotKey <= rhs;
                            });
                        const auto* lastIt = std::lower_bound(
                            partitions.begin(),
                            partitions.end(),
                            upperBound,
                            [&] (const TPartitionSnapshotPtr& lhs, TLegacyKey rhs) {
                                return lhs->PivotKey < rhs;
                            });

                        for (const auto* it = firstIt; it != lastIt; ++it) {
                            for (const auto& store : (*it)->Stores) {
                                addStore(store);
                            }
                        }
                    }

                    if (subrequest.fetch_samples()) {
                        auto samples = GatherSamples(
                            tabletSnapshot,
                            lowerBound,
                            upperBound,
                            subrequest.data_size_between_samples());
                        struct TFetchTabletStoresTag {};
                        auto mergedRef = MergeRefsToRef<TFetchTabletStoresTag>(samples);
                        response->Attachments().back() = std::move(mergedRef);
                    }
                }
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION("Error fetching tablet %v stores",
                    tabletId)
                    .With("tablet_id", tabletId)
                    .With(ex);
            }
        }

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryClient::NProto, FetchTableRows)
    {
        const auto& snapshotStore = Bootstrap_->GetTabletSnapshotStore();

        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto cellId = FromProto<TCellId>(request->cell_id());
        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        auto tabletSnapshot = request->has_mount_revision()
            ? snapshotStore->GetTabletSnapshotOrThrow(tabletId, cellId, mountRevision)
            : snapshotStore->GetLatestTabletSnapshotOrThrow(tabletId, cellId);

        SetErrorManagerContext(tabletSnapshot);

        if (auto* traceContext = TryGetCurrentTraceContext()) {
            PackBaggageFromTabletSnapshot(traceContext, ETabletIOCategory::FetchTableRows, tabletSnapshot);
        }

        snapshotStore->ValidateTabletAccess(tabletSnapshot, SyncLastCommittedTimestamp);
        snapshotStore->ValidateBundleNotBanned(tabletSnapshot);
        snapshotStore->ValidateUserNotBanned(GetCurrentAuthenticationIdentity().User);

        if (tabletSnapshot->PhysicalSchema->IsSorted()) {
            THROW_ERROR_EXCEPTION("Fetching rows for sorted tablets is not implemented");
        }

        if (!request->has_tablet_index()) {
            THROW_ERROR_EXCEPTION("Missing obligatory \"tablet_index\" parameter");
        }

        if (!request->has_row_index()) {
            THROW_ERROR_EXCEPTION("Missing obligatory \"row_index\" parameter");
        }

        if (!request->has_max_row_count()) {
            THROW_ERROR_EXCEPTION("Missing obligatory \"max_row_count\" parameter");
        }

        if (!request->has_max_data_weight()) {
            THROW_ERROR_EXCEPTION("Missing obligatory \"max_data_weight\" parameter");
        }

        context->AnnotateRequest()
            .With("TabletId", tabletId)
            .With("CellId", cellId)
            .With("TabletIndex", request->tablet_index())
            .With("RowIndex", request->row_index())
            .With("MaxRowCount", request->max_row_count())
            .With("MaxDataWeight", request->max_data_weight());

        auto trimmedRowCount = tabletSnapshot->TabletRuntimeData->TrimmedRowCount.load();
        YT_TLOG_DEBUG("Loading current trimmed row count from tablet runtime data")
            .With("TabletId", tabletId)
            .With("TrimmedRowCount", trimmedRowCount);

        auto rowIndex = request->row_index();
        if (trimmedRowCount > rowIndex) {
            YT_TLOG_DEBUG("Some of the desired rows are trimmed; reading from first untrimmed row")
                .With("RowIndex", rowIndex)
                .With("TrimmedRowCount", trimmedRowCount);
            rowIndex = trimmedRowCount;
        }

        const auto& orderedStores = tabletSnapshot->OrderedStores;

        IOrderedStorePtr desiredStore;

        YT_TLOG_DEBUG("Searching for appropriate ordered store to fetch rows from")
            .With("TabletId", tabletId)
            .With("StoreCount", orderedStores.size())
            .With("RowIndex", rowIndex);

        TServiceProfilerGuard profilerGuard;

        auto profilingUser = GetCurrentProfilingUser();
        auto* counters = tabletSnapshot->TableProfiler->GetQueryServiceCounters(profilingUser);
        profilerGuard.Start(counters->FetchTableRows);

        if (!orderedStores.empty()) {
            // We want to find the first store containing rows with row indices >= rowIndex.
            // Ex:
            //    0      1      2       3
            // [3....][11...][23....][30...]
            // For rowIndex = 3-10 we want to read from store 0, for 11-22 from store 1, etc.
            // For rowIndex < 3 we want to read from store 0.
            const auto* desiredStoreIt = std::upper_bound(
                orderedStores.begin(),
                orderedStores.end(),
                rowIndex,
                [] (i64 rowIndex, const IOrderedStorePtr& store) {
                    return store->GetStartingRowIndex() > rowIndex;
                });

            desiredStore = *std::ranges::prev(desiredStoreIt, /*n*/ 1, /*bound*/ orderedStores.begin());
        }

        auto throttler = GetUserBackendOutThrottler();

        if (!desiredStore) {
            ProcessFetchRowsResult(
                context,
                throttler,
                TFetchRowsFromOrderedStoreResult{ .Rowsets = {} });
            context->Reply();
            return;
        }

        YT_TLOG_DEBUG("Found store to read from")
            .With("StoreId", desiredStore->GetId())
            .With("StartingRowIndex", desiredStore->GetStartingRowIndex())
            .With("RowCount", desiredStore->GetRowCount());

        TClientChunkReadOptions chunkReadOptions;
        if (request->options().has_workload_descriptor()) {
            chunkReadOptions.WorkloadDescriptor =
                FromProto<TWorkloadDescriptor>(request->options().workload_descriptor());
        }
        chunkReadOptions.ReadSessionId = TReadSessionId::Create();
        chunkReadOptions.MemoryUsageTracker = Bootstrap_
            ->GetNodeMemoryUsageTracker()
            ->WithCategory(EMemoryCategory::FetchTableRows);
        chunkReadOptions.InitialQueryKind = EInitialQueryKind::FetchRows;

        auto resultFuture = FetchRowsFromOrderedStore(
            std::move(tabletSnapshot),
            desiredStore,
            request->tablet_index(),
            rowIndex,
            request->max_row_count(),
            request->max_data_weight(),
            MaxPullQueueResponseDataWeight_.load(std::memory_order::relaxed),
            std::move(chunkReadOptions),
            std::move(profilingUser),
            GetCurrentInvoker());

        if (auto maybeResult = resultFuture.AsUnique().TryGet()) {
            ProcessFetchRowsResult(
                context,
                throttler,
                std::move(maybeResult->ValueOrThrow()));
            context->Reply();
        } else {
            context->ReplyFrom(
                resultFuture.AsUnique().Apply(BIND(
                [
                    context = context,
                    throttler = std::move(throttler),
                    profilerGuard = std::move(profilerGuard)
                ] (TFetchRowsFromOrderedStoreResult&& result) {
                    ProcessFetchRowsResult(context, throttler, std::move(result));
                })),
                GetCurrentInvoker());
        }
    }

    static void ProcessFetchRowsResult(
        const TCtxFetchTableRowsPtr& context,
        const IThroughputThrottlerPtr& throttler,
        TFetchRowsFromOrderedStoreResult result)
    {
        context->AnnotateResponse()
            .With("RowCount", result.RowCount)
            .With("DataWeight", result.DataWeight);

        auto* response = &context->Response();
        response->Attachments() = std::move(result.Rowsets);
        response->set_response_size_limit_reached(result.ResponseSizeLimitReached);
        throttler->Acquire(GetAttachmentBytes(response));
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryClient::NProto, GetOrderedTabletSafeTrimRowCount)
    {
        context->AnnotateRequest()
            .With("Subrequests", request->subrequests_size());

        std::vector<TFuture<i64>> asyncSubrequests;
        asyncSubrequests.reserve(request->subrequests_size());

        for (const auto& subrequest : request->subrequests()) {
            asyncSubrequests.push_back(BIND(
                &TQueryService::GetOrderedTabletSafeTrimRowCountImpl,
                MakeStrong(this),
                FromProto<TTabletId>(subrequest.tablet_id()),
                FromProto<TCellId>(subrequest.cell_id()),
                YT_OPTIONAL_FROM_PROTO(subrequest, mount_revision, NHydra::TRevision),
                FromProto<NTransactionClient::TTimestamp>(subrequest.timestamp()))
                .AsyncVia(GetCurrentInvoker())
                .Run());
        }

        auto subresponseOrErrors = WaitFor(AllSet(std::move(asyncSubrequests)))
            .ValueOrThrow();

        for (const auto& subresponseOrError : subresponseOrErrors) {
            auto* protoSubresponse = response->add_subresponses();

            if (subresponseOrError.IsOK()) {
                protoSubresponse->set_safe_trim_row_count(subresponseOrError.Value());
            } else {
                ToProto(protoSubresponse->mutable_error(), subresponseOrError);
            }
        }

        context->Reply();
    }

    i64 GetOrderedTabletSafeTrimRowCountImpl(
        TTabletId tabletId,
        TCellId cellId,
        std::optional<TRevision> mountRevision,
        TTimestamp timestamp)
    {
        const auto& snapshotStore = Bootstrap_->GetTabletSnapshotStore();

        auto tabletSnapshot = mountRevision
            ? snapshotStore->GetTabletSnapshotOrThrow(tabletId, cellId, *mountRevision)
            : snapshotStore->GetLatestTabletSnapshotOrThrow(tabletId, cellId);

        SetErrorManagerContext(tabletSnapshot);

        snapshotStore->ValidateTabletAccess(tabletSnapshot, SyncLastCommittedTimestamp);
        snapshotStore->ValidateBundleNotBanned(tabletSnapshot);

        if (tabletSnapshot->PhysicalSchema->IsSorted()) {
            THROW_ERROR_EXCEPTION("Finding stores for sorted tablets is not implemented");
        }

        const auto& orderedStores = tabletSnapshot->OrderedStores;

        // In practice, this should rarely happen, since there is almost always at least one active store.
        if (orderedStores.empty()) {
            YT_TLOG_DEBUG("Ordered stores are empty")
                .With("TabletId", tabletId)
                .With("Timestamp", timestamp)
                .With("SafeToTrimRowCount", tabletSnapshot->TotalRowCount);

            return tabletSnapshot->TotalRowCount;
        }

        // Should match TabletManaget::ValidateTrimmedRowCountPrecedeReplication
        auto requestedTimestamp = timestamp;
        if (auto replicationCard = tabletSnapshot->TabletRuntimeData->ReplicationCard.Acquire();
            replicationCard && !replicationCard->Replicas.empty())
        {
            if (const auto& progress = tabletSnapshot->TabletRuntimeData->ReplicationProgress.Acquire()) {
                auto chaosReplicationMinTimestamp = GetReplicationCardProgressMinTimestamp(
                    *replicationCard,
                    progress->Segments[0].LowerKey,
                    progress->UpperKey);

                timestamp = std::min(timestamp, chaosReplicationMinTimestamp);
            }
        }

        struct TStoreSnapshot
        {
            TStoreId Id;
            i64 StartRowIndex = 0;
            i64 FinishRowIndex = 0;
            TTimestamp MinTimestamp = NullTimestamp;
            TTimestamp MaxTimestamp = NullTimestamp;
        };
        std::vector<TStoreSnapshot> storeSnapshots;
        storeSnapshots.reserve(orderedStores.size());
        for (const auto& store : orderedStores) {
            // NB: Row count must be older than timestamps, so that we don't return row indexes past the saved timestamps.
            auto rowCount = store->GetRowCount();
            storeSnapshots.push_back({
                .Id = store->GetId(),
                // NB: StartingRowIndex shouldn't change in flight.
                .StartRowIndex = store->GetStartingRowIndex(),
                .FinishRowIndex = store->GetStartingRowIndex() + rowCount,
                .MinTimestamp = store->GetMinTimestamp(),
                .MaxTimestamp = store->GetMaxTimestamp(),
            });
            // NB: FinishRowIndex, MinTimestamp and MaxTimestamp might be inconsistent with each other.
        }

        // We want to find the first store containing timestamps >= T.
        //
        // For this we look for the first store S, such that T <= S->GetMaxTimestamp().
        // Ex:
        //    0         1        2         3
        // [3....10][11...20][23....27][30...37] (numbers are timestamps of rows)
        // For T <= 10 we want to return information about store 0.
        // For 10 < T <= 20 we want to return information about store 1.
        // For 20 < T <= 27 we want to return information about store 2.
        // For 27 < T <= 37 we want to return information about store 3.
        // For T > 37 we want to return indexes [38, +inf) and no store information.
        //
        // Since timestamps are not guaranteed to be monotonous, we have to use a linear search.
        const auto* desiredStoreIt = std::find_if(
            storeSnapshots.begin(),
            storeSnapshots.end(),
            [&timestamp] (const TStoreSnapshot& store) {
                return store.MaxTimestamp >= timestamp;
            });

        // Empty stores do not satisfy the predicate used in the std::find_if call above, since their
        // max timestamp is -inf.
        // The list of ordered stores is produced from a mapping of the form [startingRowIndex -> store],
        // so only the last store can potentially be empty. This is perfectly fine for us.

        if (desiredStoreIt == storeSnapshots.end()) {
            const auto& lastStore = storeSnapshots.back();
            i64 rowCount = lastStore.FinishRowIndex;

            YT_TLOG_DEBUG("Using the last store")
                .With("TabletId", tabletId)
                .With("Timestamp", timestamp)
                .With("RequestedTimestamp", requestedTimestamp)
                .With("SafeToTrimRowCount", rowCount);

            return rowCount;
        } else {
            i64 rowCount = desiredStoreIt->StartRowIndex;

            YT_TLOG_DEBUG("Store found")
                .With("TabletId", tabletId)
                .With("StoreId", desiredStoreIt->Id)
                .With("Timestamp", timestamp)
                .With("RequestedTimestamp", requestedTimestamp)
                .With("SafeToTrimRowCount", rowCount);

            return rowCount;
        }
    }

    void OnDynamicConfigChanged(
        const TClusterNodeDynamicConfigPtr& /*oldConfig*/,
        const TClusterNodeDynamicConfigPtr& newConfig)
    {
        RejectUponThrottlerOverdraft_.store(
            newConfig->QueryAgent->RejectUponThrottlerOverdraft.value_or(Config_->RejectUponThrottlerOverdraft));
        RejectInMemoryRequestsUponThrottlerOverdraft_.store(
            newConfig->QueryAgent->RejectInMemoryRequestsUponThrottlerOverdraft);
        MaxPullQueueResponseDataWeight_.store(
            newConfig->QueryAgent->MaxPullQueueResponseDataWeight.value_or(Config_->MaxPullQueueResponseDataWeight));
        AccountUserBackendOutTraffic_.store(
            newConfig->QueryAgent->AccountUserBackendOutTraffic.value_or(Config_->AccountUserBackendOutTraffic));
        UseQueryPoolForLookups_.store(
            newConfig->QueryAgent->UseQueryPoolForLookups.value_or(Config_->UseQueryPoolForLookups));
        UseQueryPoolForInMemoryLookups_.store(
            newConfig->QueryAgent->UseQueryPoolForInMemoryLookups.value_or(Config_->UseQueryPoolForInMemoryLookups));
        UseQueryPoolForPullRows_.store(
            newConfig->QueryAgent->UseQueryPoolForPullRows.value_or(Config_->UseQueryPoolForPullRows));
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryClient::NProto, CreateDistributedSession)
    {
        auto sessionId = FromProto<TDistributedSessionId>(request->session_id());
        auto retentionTime = FromProto<TDuration>(request->retention_time());
        auto codecId = FromProto<ECodec>(request->codec());

        context->AnnotateRequest()
            .With("DistributedSessionId", sessionId)
            .With("CodecId", codecId);

        auto memoryLimitPerNode = YT_OPTIONAL_FROM_PROTO(*request, memory_limit_per_node);

        auto memoryChunkProvider = MemoryProvider_->GetOrCreateProvider(
            ToString(sessionId),
            memoryLimitPerNode.value_or(std::numeric_limits<ui64>::max()),
            MemoryTracker_);

        DistributedSessionManager_->GetDistributedSessionOrCreate(
            sessionId,
            retentionTime,
            codecId,
            std::move(memoryLimitPerNode),
            std::move(memoryChunkProvider));

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryClient::NProto, PingDistributedSession)
    {
        auto sessionId = FromProto<TDistributedSessionId>(request->session_id());
        auto session = DistributedSessionManager_->GetDistributedSessionOrThrow(sessionId);

        context->AnnotateRequest()
            .With("DistributedSessionId", sessionId);

        session->RenewLease();

        auto propagated = FromProto<std::vector<std::string>>(request->nodes_with_propagated_session());
        session->ErasePropagationAddresses(propagated);
        ToProto(response->mutable_nodes_to_propagate_session_onto(), session->GetPropagationAddresses());

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryClient::NProto, CloseDistributedSession)
    {
        auto sessionId = FromProto<TDistributedSessionId>(request->session_id());

        context->AnnotateRequest()
            .With("SessionId", sessionId);

        if (DistributedSessionManager_->CloseDistributedSession(sessionId)) {
            YT_TLOG_DEBUG("Distributed query session closed remotely")
                .With("SessionId", sessionId);
        }

        context->Reply();
    }

    DECLARE_RPC_SERVICE_METHOD(NQueryClient::NProto, PushRowset)
    {
        auto sessionId = FromProto<TDistributedSessionId>(request->session_id());
        auto rowsetId = FromProto<TRowsetId>(request->rowset_id());
        auto schema = FromProto<TTableSchemaPtr>(request->schema());

        context->AnnotateRequest()
            .With("SessionId", sessionId)
            .With("RowsetId", rowsetId);

        auto session = DistributedSessionManager_->GetDistributedSessionOrThrow(sessionId);

        auto reader = CreateWireProtocolRowsetReader(
            std::move(request->Attachments()),
            session->GetCodecId(),
            schema,
            /*schemaful*/ true,
            session->GetMemoryChunkProvider(),
            Logger);

        session->InsertOrThrow(rowsetId, std::move(reader), std::move(schema));

        context->Reply();
    }
};

IServicePtr CreateQueryService(
    TQueryAgentConfigPtr config,
    NTabletNode::IBootstrap* bootstrap)
{
    return New<TQueryService>(config, bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueryAgent
