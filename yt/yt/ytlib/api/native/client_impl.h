#pragma once

#include "client.h"
#include "options.h"
#include "private.h"

#include <yt/yt/ytlib/chaos_client/alien_cell.h>

#include <yt/yt/ytlib/chunk_client/chunk_service_proxy.h>

#include <yt/yt/ytlib/chunk_pools/public.h>

#include <yt/yt/ytlib/tablet_client/public.h>

#include <yt/yt/ytlib/controller_agent/job_prober_service_proxy.h>
#include <yt/yt/ytlib/controller_agent/proto/job.pb.h>

#include <yt/yt/ytlib/job_prober_client/job_prober_service_proxy.h>

#include <yt/yt/ytlib/query_client/executor.h>
#include <yt/yt/ytlib/query_client/query_service_proxy.h>

#include <yt/yt/ytlib/node_tracker_client/public.h>

#include <yt/yt/ytlib/object_client/master_ypath_proxy.h>
#include <yt/yt/ytlib/object_client/object_service_cache.h>
#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/ytlib/bundle_controller/bundle_controller_service_proxy.h>

#include <yt/yt/ytlib/scheduler/helpers.h>

#include <yt/yt/ytlib/scheduler/scheduler_service_proxy.h>

#include <yt/yt/ytlib/security_client/public.h>

#include <yt/yt/ytlib/table_client/table_ypath_proxy.h>

#include <yt/yt/ytlib/tablet_client/table_replica_ypath.h>
#include <yt/yt/ytlib/tablet_client/master_tablet_service.h>

#include <yt/yt/ytlib/transaction_client/public.h>

#include <yt/yt/library/query/base/ast.h>

#include <yt/yt/library/syncmap/map.h>

#include <yt/yt/client/chaos_client/replication_card.h>

#include <yt/yt/client/security_client/public.h>

#include <yt/yt/client/api/internal_client.h>
#include <yt/yt/client/bundle_controller_client/bundle_controller_settings.h>

#include <yt/yt/client/query_client/query_builder.h>

#include <yt/yt/client/table_client/tracked_memory_chunk_provider.h>

#include <yt/yt/flow/library/cpp/client/controller/controller_service_proxy.h>

#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/core/rpc/public.h>

#include <yt/yt/core/ypath/public.h>

#include <yt/yt/core/yson/public.h>

#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/core/misc/lazy_ptr.h>

namespace NYT::NApi::NNative {

////////////////////////////////////////////////////////////////////////////////

// TODO(omgronny): Do we really two separate vectors for finished and running jobs?
struct TListJobsFromControllerAgentResult
{
    std::vector<TJob> FinishedJobs;
    int TotalFinishedJobCount = 0;
    std::vector<TJob> InProgressJobs;
    int TotalInProgressJobCount = 0;
};

////////////////////////////////////////////////////////////////////////////////

struct TMountAndReplicasInfo
{
    NTabletClient::TTableMountInfoPtr MountInfo;
    TTableReplicaInfoPtrList Replicas;
};

struct TExecuteTabletServiceRequestOptions
{
    bool AllowSequoia = true;
    std::optional<NObjectClient::EMasterFeature> RequiredServerFeature;
};

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TClient)

class TClient
    : public IClient
    , public NApi::IInternalClient
    , public NApi::TClusterAwareClientBase
{
public:
    TClient(
        IConnectionPtr connection,
        const TClientOptions& options,
        INodeMemoryTrackerPtr memoryTracker);

    NApi::IConnectionPtr GetConnection() override;
    const NTabletClient::ITableMountCachePtr& GetTableMountCache() override;
    const NChaosClient::IReplicationCardCachePtr& GetReplicationCardCache() override;
    const NTransactionClient::ITimestampProviderPtr& GetTimestampProvider() override;
    const IConnectionPtr& GetNativeConnection() override;
    const NTransactionClient::TTransactionManagerPtr& GetTransactionManager() override;
    const TClientCounters& GetCounters() const override;
    const IMemoryUsageTrackerPtr& GetHeavyRequestMemoryUsageTracker() const override;
    NQueryClient::IFunctionRegistryPtr GetFunctionRegistry() override;
    NQueryClient::TFunctionImplCachePtr GetFunctionImplCache() override;

    const TClientOptions& GetOptions() override;

    NRpc::IChannelPtr GetMasterChannelOrThrow(
        EMasterChannelKind kind,
        NObjectClient::TCellTag cellTag = NObjectClient::PrimaryMasterCellTagSentinel) override;
    NRpc::IChannelPtr GetCypressChannelOrThrow(
        EMasterChannelKind kind,
        NObjectClient::TCellTag cellTag = NObjectClient::PrimaryMasterCellTagSentinel) override;
    NRpc::IChannelPtr GetCellChannelOrThrow(NObjectClient::TCellId cellId) override;
    NRpc::IChannelPtr GetSchedulerChannel() override;
    const NNodeTrackerClient::INodeChannelFactoryPtr& GetChannelFactory() override;

    void Terminate() override;

    bool DoesOperationsArchiveExist() override;

    // Transactions
    TFuture<ITransactionPtr> StartNativeTransaction(
        NTransactionClient::ETransactionType type,
        const TTransactionStartOptions& options) override;
    ITransactionPtr AttachNativeTransaction(
        NCypressClient::TTransactionId transactionId,
        const TTransactionAttachOptions& options) override;
    TFuture<NApi::ITransactionPtr> StartTransaction(
        NTransactionClient::ETransactionType type,
        const TTransactionStartOptions& options) override;
    NApi::ITransactionPtr AttachTransaction(
        NTransactionClient::TTransactionId transactionId,
        const TTransactionAttachOptions& options) override;
    NApi::IPrerequisitePtr AttachPrerequisite(
        NObjectClient::TObjectId prerequisiteId,
        const TPrerequisiteAttachOptions& options) override;

    TFuture<NYson::TYsonString> GetConnectionOrchidValue(
        const NApi::TGetConnectionOrchidValueOptions& options = {}) override;

#define DROP_BRACES(...) __VA_ARGS__
#define IMPLEMENT_OVERLOADED_METHOD(returnType, method, doMethod, signature, args) \
private: \
    returnType doMethod signature; \
\
public: \
    TFuture<returnType> method signature override \
    { \
        return Execute( \
            TStringBuf(#method), \
            options, \
            BIND( \
                &TClient::doMethod, \
                Unretained(this), \
                DROP_BRACES args)); \
    }

#define IMPLEMENT_METHOD(returnType, method, signature, args) \
    IMPLEMENT_OVERLOADED_METHOD(returnType, method, Do##method, signature, args)

    IMPLEMENT_METHOD(TUnversionedLookupRowsResult, LookupRows, (
        const NYPath::TYPath& path,
        NTableClient::TNameTablePtr nameTable,
        const TSharedRange<NTableClient::TLegacyKey>& keys,
        const TLookupRowsOptions& options),
        (path, std::move(nameTable), std::move(keys), options))
    IMPLEMENT_METHOD(TVersionedLookupRowsResult, VersionedLookupRows, (
        const NYPath::TYPath& path,
        NTableClient::TNameTablePtr nameTable,
        const TSharedRange<NTableClient::TLegacyKey>& keys,
        const TVersionedLookupRowsOptions& options),
        (path, std::move(nameTable), std::move(keys), options))
    IMPLEMENT_METHOD(std::vector<TUnversionedLookupRowsResult>, MultiLookupRows, (
        const std::vector<TMultiLookupSubrequest>& subrequests,
        const TMultiLookupOptions& options),
        (subrequests, options))
    IMPLEMENT_METHOD(TSelectRowsResult, SelectRows, (
        const std::string& query,
        const TSelectRowsOptions& options),
        (query, options))
    IMPLEMENT_METHOD(TPullRowsResult, PullRows, (
        const NYPath::TYPath& path,
        const TPullRowsOptions& options),
        (path, options))
    IMPLEMENT_METHOD(NYson::TYsonString, ExplainQuery, (
        const std::string& query,
        const TExplainQueryOptions& options),
        (query, options))
    IMPLEMENT_OVERLOADED_METHOD(std::vector<NTabletClient::TTableReplicaId>, GetInSyncReplicas, DoGetInSyncReplicasWithKeys, (
        const NYPath::TYPath& path,
        const NTableClient::TNameTablePtr& nameTable,
        const TSharedRange<NTableClient::TLegacyKey>& keys,
        const TGetInSyncReplicasOptions& options),
        (path, nameTable, keys, options))
    IMPLEMENT_OVERLOADED_METHOD(std::vector<NTabletClient::TTableReplicaId>, GetInSyncReplicas, DoGetInSyncReplicasWithoutKeys, (
        const NYPath::TYPath& path,
        const TGetInSyncReplicasOptions& options),
        (path, options))
    IMPLEMENT_METHOD(std::vector<TTabletInfo>, GetTabletInfos, (
        const NYPath::TYPath& path,
        const std::vector<int>& tabletIndexes,
        const TGetTabletInfosOptions& options),
        (path, tabletIndexes, options))
    IMPLEMENT_METHOD(TGetTabletErrorsResult, GetTabletErrors, (
        const NYPath::TYPath& path,
        const TGetTabletErrorsOptions& options),
        (path, options))
    IMPLEMENT_METHOD(void, MountTable, (
        const NYPath::TYPath& path,
        const TMountTableOptions& options),
        (path, options))
    IMPLEMENT_METHOD(void, UnmountTable, (
        const NYPath::TYPath& path,
        const TUnmountTableOptions& options),
        (path, options))
    IMPLEMENT_METHOD(void, RemountTable, (
        const NYPath::TYPath& path,
        const TRemountTableOptions& options),
        (path, options))
    IMPLEMENT_METHOD(void, FreezeTable, (
        const NYPath::TYPath& path,
        const TFreezeTableOptions& options),
        (path, options))
    IMPLEMENT_METHOD(void, UnfreezeTable, (
        const NYPath::TYPath& path,
        const TUnfreezeTableOptions& options),
        (path, options))
    IMPLEMENT_METHOD(void, CancelTabletTransition, (
        NTabletClient::TTabletId tabletId,
        const TCancelTabletTransitionOptions& options),
        (tabletId, options))
    IMPLEMENT_OVERLOADED_METHOD(void, ReshardTable, DoReshardTableWithPivotKeys, (
        const NYPath::TYPath& path,
        const std::vector<NTableClient::TLegacyOwningKey>& pivotKeys,
        const TReshardTableOptions& options),
        (path, pivotKeys, options))
    IMPLEMENT_OVERLOADED_METHOD(void, ReshardTable, DoReshardTableWithTabletCount, (
        const NYPath::TYPath& path,
        int tabletCount,
        const TReshardTableOptions& options),
        (path, tabletCount, options))
    IMPLEMENT_METHOD(std::vector<NTabletClient::TTabletActionId>, ReshardTableAutomatic, (
        const NYPath::TYPath& path,
        const TReshardTableAutomaticOptions& options),
        (path, options))
    IMPLEMENT_METHOD(void, AlterTable, (
        const NYPath::TYPath& path,
        const TAlterTableOptions& options),
        (path, options))
    IMPLEMENT_METHOD(void, TrimTable, (
        const NYPath::TYPath& path,
        int tabletIndex,
        i64 trimmedRowCount,
        const TTrimTableOptions& options),
        (path, tabletIndex, trimmedRowCount, options))
    IMPLEMENT_METHOD(void, AlterTableReplica, (
        NTabletClient::TTableReplicaId replicaId,
        const TAlterTableReplicaOptions& options),
        (replicaId, options))
    IMPLEMENT_METHOD(NYson::TYsonString, GetTablePivotKeys, (
        const NYPath::TYPath& path,
        const TGetTablePivotKeysOptions& options),
        (path, options))
    IMPLEMENT_METHOD(void, CreateTableBackup, (
        const TBackupManifestPtr& manifest,
        const TCreateTableBackupOptions& options),
        (manifest, options))
    IMPLEMENT_METHOD(void, RestoreTableBackup, (
        const TBackupManifestPtr& manifest,
        const TRestoreTableBackupOptions& options),
        (manifest, options))
    IMPLEMENT_METHOD(std::vector<NTabletClient::TTabletActionId>, BalanceTabletCells, (
        const std::string& tabletCellBundle,
        const std::vector< NYPath::TYPath>& movableTables,
        const TBalanceTabletCellsOptions& options),
        (tabletCellBundle, movableTables, options))
    IMPLEMENT_METHOD(NChaosClient::TReplicationCardPtr, GetReplicationCard, (
        NChaosClient::TReplicationCardId replicationCardId,
        const TGetReplicationCardOptions& options = {}),
        (replicationCardId, options))
    IMPLEMENT_METHOD(void, UpdateChaosTableReplicaProgress, (
        NChaosClient::TReplicaId replicaId,
        const TUpdateChaosTableReplicaProgressOptions& options = {}),
        (replicaId, options))
    IMPLEMENT_METHOD(void, AlterReplicationCard, (
        NChaosClient::TReplicationCardId replicationCardId,
        const TAlterReplicationCardOptions& options = {}),
        (replicationCardId, options))

    IMPLEMENT_METHOD(TPullQueueResult, PullQueue, (
        const NYPath::TRichYPath& queuePath,
        i64 offset,
        int partitionIndex,
        const NQueueClient::TQueueRowBatchReadOptions& rowBatchReadOptions,
        const TPullQueueOptions& options = {}),
        (queuePath, offset, partitionIndex, rowBatchReadOptions, options))

    IMPLEMENT_METHOD(TPullQueueResult, PullQueueUnauthenticated, (
        const NYPath::TRichYPath& queuePath,
        i64 offset,
        int partitionIndex,
        const NQueueClient::TQueueRowBatchReadOptions& rowBatchReadOptions,
        const TPullQueueOptions& options = {}),
        (queuePath, offset, partitionIndex, rowBatchReadOptions, options))

    IMPLEMENT_METHOD(TPullQueueResult, PullQueueConsumer, (
        const NYPath::TRichYPath& consumerPath,
        const NYPath::TRichYPath& queuePath,
        std::optional<i64> offset,
        int partitionIndex,
        const NQueueClient::TQueueRowBatchReadOptions& rowBatchReadOptions,
        const TPullQueueConsumerOptions& options = {}),
        (consumerPath, queuePath, offset, partitionIndex, rowBatchReadOptions, options))

    IMPLEMENT_METHOD(void, RegisterQueueConsumer, (
        const NYPath::TRichYPath& queuePath,
        const NYPath::TRichYPath& consumerPath,
        bool vital,
        const TRegisterQueueConsumerOptions& options = {}),
        (queuePath, consumerPath, vital, options))

    IMPLEMENT_METHOD(void, UnregisterQueueConsumer, (
        const NYPath::TRichYPath& queuePath,
        const NYPath::TRichYPath& consumerPath,
        const TUnregisterQueueConsumerOptions& options = {}),
        (queuePath, consumerPath, options))

    IMPLEMENT_METHOD(std::vector<TListQueueConsumerRegistrationsResult>, ListQueueConsumerRegistrations, (
        const std::optional<NYPath::TRichYPath>& queuePath,
        const std::optional<NYPath::TRichYPath>& consumerPath,
        const TListQueueConsumerRegistrationsOptions& options = {}),
        (queuePath, consumerPath, options))

    IMPLEMENT_METHOD(TCreateQueueProducerSessionResult, CreateQueueProducerSession, (
        const NYPath::TRichYPath& producerPath,
        const NYPath::TRichYPath& queuePath,
        const NQueueClient::TQueueProducerSessionId& sessionId,
        const TCreateQueueProducerSessionOptions& options = {}),
        (producerPath, queuePath, sessionId, options));

    IMPLEMENT_METHOD(void, RemoveQueueProducerSession, (
        const NYPath::TRichYPath& producerPath,
        const NYPath::TRichYPath& queuePath,
        const NQueueClient::TQueueProducerSessionId& sessionId,
        const TRemoveQueueProducerSessionOptions& options = {}),
        (producerPath, queuePath, sessionId, options));

    IMPLEMENT_METHOD(NQueryTrackerClient::TQueryId, StartQuery, (
        NQueryTrackerClient::EQueryEngine engine,
        const std::string& query,
        const TStartQueryOptions& options = {}),
        (engine, query, options))
    IMPLEMENT_METHOD(void, AbortQuery, (
        NQueryTrackerClient::TQueryId queryId,
        const TAbortQueryOptions& options = {}),
        (queryId, options))
    IMPLEMENT_METHOD(TQueryResult, GetQueryResult, (
        NQueryTrackerClient::TQueryId queryId,
        i64 resultIndex = 0,
        const TGetQueryResultOptions& options = {}),
        (queryId, resultIndex, options))
    IMPLEMENT_METHOD(IUnversionedRowsetPtr, ReadQueryResult, (
        NQueryTrackerClient::TQueryId queryId,
        i64 resultIndex = 0,
        const TReadQueryResultOptions& options = {}),
        (queryId, resultIndex, options))
    IMPLEMENT_METHOD(TQuery, GetQuery, (
        NQueryTrackerClient::TQueryId queryId,
        const TGetQueryOptions& options = {}),
        (queryId, options))
    IMPLEMENT_METHOD(TListQueriesResult, ListQueries, (
        const TListQueriesOptions& options = {}),
        (options))
    IMPLEMENT_METHOD(void, AlterQuery, (
        NQueryTrackerClient::TQueryId queryId,
        const TAlterQueryOptions& options = {}),
        (queryId, options))
    IMPLEMENT_METHOD(TGetQueryTrackerInfoResult, GetQueryTrackerInfo, (
        const TGetQueryTrackerInfoOptions& options = {}),
        (options))
    IMPLEMENT_METHOD(TGetQueryDeclaredParametersInfoResult, GetQueryDeclaredParametersInfo, (
        const TGetQueryDeclaredParametersInfoOptions& options = {}),
        (options))

    IMPLEMENT_METHOD(NYson::TYsonString, GetNode, (
        const NYPath::TYPath& path,
        const TGetNodeOptions& options),
        (path, options))
    IMPLEMENT_METHOD(void, SetNode, (
        const NYPath::TYPath& path,
        const NYson::TYsonString& value,
        const TSetNodeOptions& options),
        (path, value, options))
    IMPLEMENT_METHOD(void, MultisetAttributesNode, (
        const NYPath::TYPath& path,
        const NYTree::IMapNodePtr& attributes,
        const TMultisetAttributesNodeOptions& options),
        (path, attributes, options))
    IMPLEMENT_METHOD(void, RemoveNode, (
        const NYPath::TYPath& path,
        const TRemoveNodeOptions& options),
        (path, options))
    IMPLEMENT_METHOD(NYson::TYsonString, ListNode, (
        const NYPath::TYPath& path,
        const TListNodeOptions& options),
        (path, options))
    IMPLEMENT_METHOD(NCypressClient::TNodeId, CreateNode, (
        const NYPath::TYPath& path,
        NObjectClient::EObjectType type,
        const TCreateNodeOptions& options),
        (path, type, options))
    IMPLEMENT_METHOD(TLockNodeDetailedResult, LockNodeDetailed, (
        const NYPath::TYPath& path,
        NCypressClient::ELockMode mode,
        const TLockNodeOptions& options),
        (path, mode, options))
    IMPLEMENT_METHOD(TLockNodeResult, LockNode, (
        const NYPath::TYPath& path,
        NCypressClient::ELockMode mode,
        const TLockNodeOptions& options),
        (path, mode, options))
    IMPLEMENT_METHOD(void, UnlockNode, (
        const NYPath::TYPath& path,
        const TUnlockNodeOptions& options),
        (path, options))
    IMPLEMENT_METHOD(NCypressClient::TNodeId, CopyNode, (
        const NYPath::TYPath& srcPath,
        const NYPath::TYPath& dstPath,
        const TCopyNodeOptions& options),
        (srcPath, dstPath, options))
    IMPLEMENT_METHOD(NCypressClient::TNodeId, MoveNode, (
        const NYPath::TYPath& srcPath,
        const NYPath::TYPath& dstPath,
        const TMoveNodeOptions& options),
        (srcPath, dstPath, options))
    IMPLEMENT_METHOD(NCypressClient::TNodeId, LinkNode, (
        const NYPath::TYPath& srcPath,
        const NYPath::TYPath& dstPath,
        const TLinkNodeOptions& options),
        (srcPath, dstPath, options))
    IMPLEMENT_METHOD(void, ConcatenateNodes, (
        const std::vector<NYPath::TRichYPath>& srcPaths,
        const NYPath::TRichYPath& dstPath,
        const TConcatenateNodesOptions& options),
        (srcPaths, dstPath, options))
    IMPLEMENT_METHOD(void, ExternalizeNode, (
        const NYPath::TYPath& path,
        NObjectClient::TCellTag cellTag,
        const TExternalizeNodeOptions& options),
        (path, cellTag, options))
    IMPLEMENT_METHOD(bool, NodeExists, (
        const NYPath::TYPath& path,
        const TNodeExistsOptions& options),
        (path, options))
    IMPLEMENT_METHOD(NObjectClient::TObjectId, CreateObject, (
        NObjectClient::EObjectType type,
        const TCreateObjectOptions& options),
        (type, options))

    TFuture<IFileReaderPtr> CreateFileReader(
        const NYPath::TYPath& path,
        const TFileReaderOptions& options) override;
    IFileWriterPtr CreateFileWriter(
        const NYPath::TRichYPath& path,
        const TFileWriterOptions& options) override;

    IMPLEMENT_METHOD(TFilePartitions, PartitionFile, (
        const NYPath::TYPath& path,
        const std::vector<TFileReadRange>& ranges,
        const TPartitionFileOptions& options),
        (path, ranges, options))
    TFuture<IFileReaderPtr> CreateFilePartitionReader(
        const TFilePartitionCookiePtr& cookie,
        const TReadFilePartitionOptions& options) override;

    IJournalReaderPtr CreateJournalReader(
        const NYPath::TYPath& path,
        const TJournalReaderOptions& options) override;
    IJournalWriterPtr CreateJournalWriter(
        const NYPath::TYPath& path,
        const TJournalWriterOptions& options) override;

    TFuture<ITableReaderPtr> CreateTableReader(
        const NYPath::TRichYPath& path,
        const TTableReaderOptions& options) override;
    TFuture<ITableWriterPtr> CreateTableWriter(
        const NYPath::TRichYPath& path,
        const NApi::TTableWriterOptions& options) override;

    TFuture<TSkynetSharePartsLocationsPtr> LocateSkynetShare(
        const NYPath::TRichYPath& path,
        const TLocateSkynetShareOptions& options) override;

    IMPLEMENT_METHOD(std::vector<NTableClient::TColumnarStatistics>, GetColumnarStatistics, (
        const std::vector<NYPath::TRichYPath>& paths,
        const TGetColumnarStatisticsOptions& options),
        (paths, options))

    IMPLEMENT_METHOD(TDisableChunkLocationsResult, DisableChunkLocations, (
        const std::string& nodeAddress,
        const std::vector<TGuid>& locationUuids,
        const TDisableChunkLocationsOptions& options),
        (nodeAddress, locationUuids, options))

    IMPLEMENT_METHOD(TDestroyChunkLocationsResult, DestroyChunkLocations, (
        const std::string& nodeAddress,
        bool recoverUnlinkedDisks,
        const std::vector<TGuid>& locationUuids,
        const TDestroyChunkLocationsOptions& options),
        (nodeAddress, recoverUnlinkedDisks, locationUuids, options))

    IMPLEMENT_METHOD(TResurrectChunkLocationsResult, ResurrectChunkLocations, (
        const std::string& nodeAddress,
        const std::vector<TGuid>& locationUuids,
        const TResurrectChunkLocationsOptions& options),
        (nodeAddress, locationUuids, options))

    IMPLEMENT_METHOD(TRequestRestartResult, RequestRestart, (
        const std::string& nodeAddress,
        const TRequestRestartOptions& options),
        (nodeAddress, options))

    IMPLEMENT_METHOD(TMultiTablePartitions, PartitionTables, (
        const std::vector<NYPath::TRichYPath>& paths,
        const TPartitionTablesOptions& options),
        (paths, options))

    TFuture<ITablePartitionReaderPtr> CreateTablePartitionReader(
        const TTablePartitionCookiePtr& cookie,
        const TReadTablePartitionOptions& options) override;

    TFuture<IFormattedTableReaderPtr> CreateFormattedTableReader(
        const NYPath::TRichYPath& path,
        const NYson::TYsonString& format,
        const TTableReaderOptions& options) override;

    TFuture<IFormattedTableReaderPtr> CreateFormattedTablePartitionReader(
        const TTablePartitionCookiePtr& cookie,
        const NYson::TYsonString& format,
        const TReadTablePartitionOptions& options) override;

    IMPLEMENT_METHOD(void, TruncateJournal, (
        const NYPath::TYPath& path,
        i64 rowCount,
        const TTruncateJournalOptions& options),
        (path, rowCount, options))

    IMPLEMENT_METHOD(TGetFileFromCacheResult, GetFileFromCache, (
        const std::string& md5,
        const TGetFileFromCacheOptions& options),
        (md5, options))

    IMPLEMENT_METHOD(TPutFileToCacheResult, PutFileToCache, (
        const NYPath::TYPath& path,
        const std::string& expectedMD5,
        const TPutFileToCacheOptions& options),
        (path, expectedMD5, options))

    IMPLEMENT_METHOD(TGetCurrentUserResult, GetCurrentUser, (
        const TGetCurrentUserOptions& options),
        (options))

    IMPLEMENT_METHOD(void, AddMember, (
        const std::string& group,
        const std::string& member,
        const TAddMemberOptions& options),
        (group, member, options))
    IMPLEMENT_METHOD(void, RemoveMember, (
        const std::string& group,
        const std::string& member,
        const TRemoveMemberOptions& options),
        (group, member, options))
    IMPLEMENT_METHOD(TCheckPermissionResponse, CheckPermission, (
        const std::string& user,
        const NYPath::TYPath& path,
        NYTree::EPermission permission,
        const TCheckPermissionOptions& options),
        (user, path, permission, options))
    IMPLEMENT_METHOD(TCheckPermissionByAclResult, CheckPermissionByAcl, (
        const std::optional<std::string>& user,
        NYTree::EPermission permission,
        NYTree::INodePtr acl,
        const TCheckPermissionByAclOptions& options),
        (user, permission, acl, options))
    IMPLEMENT_METHOD(void, TransferAccountResources, (
        const std::string& srcAccount,
        const std::string& dstAccount,
        NYTree::INodePtr resourceDelta,
        const TTransferAccountResourcesOptions& options),
        (srcAccount, dstAccount, resourceDelta, options))

    IMPLEMENT_METHOD(void, TransferPoolResources, (
        const std::string& srcPool,
        const std::string& dstPool,
        const std::string& poolTree,
        NYTree::INodePtr resourceDelta,
        const TTransferPoolResourcesOptions& options),
        (srcPool, dstPool, poolTree, resourceDelta, options))

    IMPLEMENT_METHOD(void, TransferBundleResources, (
        const std::string& srcBundle,
        const std::string& dstBundle,
        NYTree::INodePtr resourceDelta,
        const TTransferBundleResourcesOptions& options),
        (srcBundle, dstBundle, resourceDelta, options))

    IMPLEMENT_METHOD(NScheduler::TOperationId, StartOperation, (
        NScheduler::EOperationType type,
        const NYson::TYsonString& spec,
        const TStartOperationOptions& options),
        (type, spec, options))
    IMPLEMENT_METHOD(void, AbortOperation, (
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const TAbortOperationOptions& options),
        (operationIdOrAlias, options))
    IMPLEMENT_METHOD(void, SuspendOperation, (
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const TSuspendOperationOptions& options),
        (operationIdOrAlias, options))
    IMPLEMENT_METHOD(void, ResumeOperation, (
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const TResumeOperationOptions& options),
        (operationIdOrAlias, options))
    IMPLEMENT_METHOD(void, CompleteOperation, (
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const TCompleteOperationOptions& options),
        (operationIdOrAlias, options))
    IMPLEMENT_METHOD(void, UpdateOperationParameters, (
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const NYson::TYsonString& parameters,
        const TUpdateOperationParametersOptions& options),
        (operationIdOrAlias, parameters, options))
    IMPLEMENT_METHOD(void, PatchOperationSpec, (
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const NScheduler::TSpecPatchList& patches,
        const TPatchOperationSpecOptions& options),
        (operationIdOrAlias, patches, options))
    IMPLEMENT_METHOD(TOperation, GetOperation, (
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const TGetOperationOptions& options),
        (operationIdOrAlias, options))
    IMPLEMENT_METHOD(void, DumpJobContext, (
        NScheduler::TJobId jobId,
        const NYPath::TYPath& path,
        const TDumpJobContextOptions& options),
        (jobId, path, options))
    IMPLEMENT_METHOD(NConcurrency::IAsyncZeroCopyInputStreamPtr, GetJobInput, (
        NScheduler::TJobId jobId,
        const TGetJobInputOptions& options),
        (jobId, options))
    IMPLEMENT_METHOD(NYson::TYsonString, GetJobInputPaths, (
        NScheduler::TJobId jobId,
        const TGetJobInputPathsOptions& options),
        (jobId, options))
    IMPLEMENT_METHOD(NYson::TYsonString, GetJobSpec, (
        NScheduler::TJobId jobId,
        const TGetJobSpecOptions& options),
        (jobId, options))
    IMPLEMENT_METHOD(TGetJobStderrResponse, GetJobStderr, (
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        NScheduler::TJobId jobId,
        const TGetJobStderrOptions& options),
        (operationIdOrAlias, jobId, options))
    IMPLEMENT_METHOD(NConcurrency::IAsyncZeroCopyInputStreamPtr, GetJobTrace, (
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        NJobTrackerClient::TJobId jobId,
        const TGetJobTraceOptions& options),
        (operationIdOrAlias, jobId, options))
    IMPLEMENT_METHOD(TSharedRef, GetJobFailContext, (
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        NScheduler::TJobId jobId,
        const TGetJobFailContextOptions& options),
        (operationIdOrAlias, jobId, options))
    IMPLEMENT_METHOD(std::vector<TOperationEvent>, ListOperationEvents, (
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const TListOperationEventsOptions& options),
        (operationIdOrAlias, options))
    IMPLEMENT_METHOD(TCheckOperationPermissionResult, CheckOperationPermission, (
        const std::string& user,
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        NYTree::EPermission permission,
        const TCheckOperationPermissionOptions& options),
        (user, operationIdOrAlias, permission, options))
    // XXX(levysotsky): The counters may be incorrect if |options.IncludeArchive| is |true|
    // and an operation is in both Cypress and archive.
    // XXX(levysotsky): The "failed_jobs_count" counter is incorrect if corresponding failed operations
    // are in archive and outside of queried range.
    IMPLEMENT_METHOD(TListOperationsResult, ListOperations, (
        const TListOperationsOptions& options),
        (options))
    IMPLEMENT_METHOD(std::vector<TJobTraceMeta>, ListJobTraces, (
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const NScheduler::TJobId jobId,
        const TListJobTracesOptions& options),
        (operationIdOrAlias, jobId, options))
    IMPLEMENT_METHOD(TListJobsResult, ListJobs, (
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const TListJobsOptions& options),
        (operationIdOrAlias, options))
    IMPLEMENT_METHOD(NYson::TYsonString, GetJob, (
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        NScheduler::TJobId jobId,
        const TGetJobOptions& options),
        (operationIdOrAlias, jobId, options))
    IMPLEMENT_METHOD(void, AbandonJob, (
        NScheduler::TJobId jobId,
        const TAbandonJobOptions& options),
        (jobId, options))
    IMPLEMENT_METHOD(TPollJobShellResponse, PollJobShell, (
        NScheduler::TJobId jobId,
        const std::optional<std::string>& shellName,
        const NYson::TYsonString& parameters,
        const TPollJobShellOptions& options),
        (jobId, shellName, parameters, options))
    IMPLEMENT_METHOD(NConcurrency::IAsyncZeroCopyInputStreamPtr, RunJobShellCommand, (
        NScheduler::TJobId jobId,
        const std::optional<std::string>& shellName,
        const std::string& command,
        const TRunJobShellCommandOptions& options),
        (jobId, shellName, command, options))
    IMPLEMENT_METHOD(void, AbortJob, (
        NScheduler::TJobId jobId,
        const TAbortJobOptions& options),
        (jobId, options))
    IMPLEMENT_METHOD(void, DumpJobProxyLog, (
        NScheduler::TJobId jobId,
        NScheduler::TOperationId operationId,
        const NYPath::TYPath& path,
        const TDumpJobProxyLogOptions& options),
        (jobId, operationId, path, options))

    IMPLEMENT_METHOD(TClusterMeta, GetClusterMeta, (
        const TGetClusterMetaOptions& options),
        (options))
    IMPLEMENT_METHOD(void, CheckClusterLiveness, (
        const TCheckClusterLivenessOptions& options),
        (options))

    IMPLEMENT_METHOD(int, BuildSnapshot, (
        const TBuildSnapshotOptions& options),
        (options))
    IMPLEMENT_METHOD(TCellIdToSnapshotIdMap, BuildMasterSnapshots, (
        const TBuildMasterSnapshotsOptions& options),
        (options))
    IMPLEMENT_METHOD(TCellIdToConsistentStateMap, GetMasterConsistentState, (
        const TGetMasterConsistentStateOptions& options),
        (options))
    IMPLEMENT_METHOD(TSequoiaSnapshotCutoff, CaptureSequoiaSnapshotCutoff, (
        const TCaptureSequoiaSnapshotCutoffOptions& options),
        (options))
    IMPLEMENT_METHOD(void, ExitReadOnly, (
        NObjectClient::TCellId cellId,
        const TExitReadOnlyOptions& options),
        (cellId, options))
    IMPLEMENT_METHOD(void, MasterExitReadOnly, (
        const TMasterExitReadOnlyOptions& options),
        (options))
    IMPLEMENT_METHOD(void, FreezeHydraPeer, (
        NObjectClient::TCellId cellId,
        const std::string& address,
        const TFreezeHydraPeerOptions& options),
        (cellId, address, options))
    IMPLEMENT_METHOD(void, TruncateChangelog, (
        NObjectClient::TCellId cellId,
        const std::string& address,
        const TTruncateChangelogOptions& options),
        (cellId, address, options))
    IMPLEMENT_METHOD(void, ScheduleRestart, (
        NObjectClient::TCellId cellId,
        const std::string& address,
        const TScheduleRestartOptions& options),
        (cellId, address, options))
    IMPLEMENT_METHOD(void, ResetDynamicallyPropagatedMasterCells, (
        const TResetDynamicallyPropagatedMasterCellsOptions& options),
        (options))
    IMPLEMENT_METHOD(void, DiscombobulateNonvotingPeers, (
        NObjectClient::TCellId cellId,
        const TDiscombobulateNonvotingPeersOptions& options),
        (cellId, options))
    IMPLEMENT_METHOD(void, SwitchLeader, (
        NObjectClient::TCellId cellId,
        const std::string& newLeaderAddress,
        const TSwitchLeaderOptions& options),
        (cellId, newLeaderAddress, options))
    IMPLEMENT_METHOD(void, ResetStateHash, (
        NObjectClient::TCellId cellId,
        const TResetStateHashOptions& options),
        (cellId, options))
    IMPLEMENT_METHOD(void, GCCollect, (
        const TGCCollectOptions& options),
        (options))
    IMPLEMENT_METHOD(void, KillProcess, (
        const std::string& address,
        const TKillProcessOptions& options),
        (address, options))
    IMPLEMENT_METHOD(std::string, WriteCoreDump, (
        const std::string& address,
        const TWriteCoreDumpOptions& options),
        (address, options))
    IMPLEMENT_METHOD(TGuid, WriteLogBarrier, (
        const std::string& address,
        const TWriteLogBarrierOptions& options),
        (address, options))
    IMPLEMENT_METHOD(std::string, WriteOperationControllerCoreDump, (
        NScheduler::TOperationId operationId,
        const TWriteOperationControllerCoreDumpOptions& options),
        (operationId, options))
    IMPLEMENT_METHOD(void, HealExecNode, (
        const std::string& address,
        const THealExecNodeOptions& options),
        (address, options))
    IMPLEMENT_METHOD(void, SuspendCoordinator, (
        NObjectClient::TCellId coordinatorCellId,
        const TSuspendCoordinatorOptions& options),
        (coordinatorCellId, options))
    IMPLEMENT_METHOD(void, ResumeCoordinator, (
        NObjectClient::TCellId coordinatorCellId,
        const TResumeCoordinatorOptions& options),
        (coordinatorCellId, options))
    IMPLEMENT_METHOD(IPrerequisitePtr, StartChaosLease, (
        const TChaosLeaseStartOptions& options = {}),
        (options))
    IMPLEMENT_METHOD(IPrerequisitePtr, AttachChaosLease, (
        NChaosClient::TChaosLeaseId chaosLeaseId,
        const TChaosLeaseAttachOptions& options = {}),
        (chaosLeaseId, options))
    IMPLEMENT_METHOD(void, PingChaosLease, (
        NChaosClient::TChaosLeaseId chaosLeaseId,
        const TChaosLeasePingOptions& options = {}),
        (chaosLeaseId, options))
    IMPLEMENT_METHOD(NChaosClient::TChaosLeasePtr, GetChaosLease, (
        NChaosClient::TChaosLeaseId chaosLeaseId,
        const TGetChaosLeaseOptions& options = {}),
        (chaosLeaseId, options))

    IMPLEMENT_METHOD(void, SetUserBanned, (
        const std::string& user,
        bool isBanned,
        const TSetUserBannedOptions& options = {}),
        (user, isBanned, options))
    IMPLEMENT_METHOD(bool, GetUserBanned, (
        const std::string& user,
        const TGetUserBannedOptions& options = {}),
        (user, options))
    IMPLEMENT_METHOD(std::vector<std::string>, ListBannedUsers, (
        const TListBannedUsersOptions& options = {}),
        (options))

    IMPLEMENT_METHOD(void, MigrateReplicationCards, (
        NObjectClient::TCellId chaosCellId,
        const TMigrateReplicationCardsOptions& options),
        (chaosCellId, options))
    IMPLEMENT_METHOD(void, SuspendChaosCells, (
        const std::vector<NObjectClient::TCellId>& cellIds,
        const TSuspendChaosCellsOptions& options),
        (cellIds, options))
    IMPLEMENT_METHOD(void, ResumeChaosCells, (
        const std::vector<NObjectClient::TCellId>& cellIds,
        const TResumeChaosCellsOptions& options),
        (cellIds, options))
    IMPLEMENT_METHOD(void, SuspendTabletCells, (
        const std::vector<NObjectClient::TCellId>& cellIds,
        const TSuspendTabletCellsOptions& options),
        (cellIds, options))
    IMPLEMENT_METHOD(void, ResumeTabletCells, (
        const std::vector<NObjectClient::TCellId>& cellIds,
        const TResumeTabletCellsOptions& options),
        (cellIds, options))
    IMPLEMENT_METHOD(TMaintenanceIdPerTarget, AddMaintenance, (
        EMaintenanceComponent component,
        const std::string& address,
        EMaintenanceType type,
        const std::string& comment,
        const TAddMaintenanceOptions& options),
        (component, address, type, comment, options))
    IMPLEMENT_METHOD(TMaintenanceCountsPerTarget, RemoveMaintenance, (
        EMaintenanceComponent component,
        const std::string& address,
        const TMaintenanceFilter& target,
        const TRemoveMaintenanceOptions& options),
        (component, address, target, options))
    IMPLEMENT_METHOD(TCollectCoverageResult, CollectCoverage, (
        const std::string& address,
        const TCollectCoverageOptions& options),
        (address, options))

    IMPLEMENT_METHOD(TSyncAlienCellsResult, SyncAlienCells, (
        const std::vector<NChaosClient::TAlienCellDescriptorLite>& alienCellDescriptors,
        const TSyncAlienCellOptions& options),
        (alienCellDescriptors, options))

    IMPLEMENT_METHOD(TSharedRef, ExecutePlugin, (
        const NYPath::TYPath& path,
        const NConcurrency::IAsyncZeroCopyInputStreamPtr& inputStream,
        const TExecutePluginOptions& options),
        (path, inputStream, options))

    IMPLEMENT_METHOD(std::vector<TSharedRef>, ReadHunks, (
        const std::vector<THunkDescriptor>& descriptors,
        const TReadHunksOptions& options),
        (descriptors, options))
    IMPLEMENT_METHOD(std::vector<THunkDescriptor>, WriteHunks, (
        const NYTree::TYPath& path,
        int tabletIndex,
        const std::vector<TSharedRef>& payloads,
        const TWriteHunksOptions& options),
        (path, tabletIndex, payloads, options))
    IMPLEMENT_METHOD(void, LockHunkStore, (
        const NYTree::TYPath& path,
        int tabletIndex,
        NTabletClient::TStoreId storeId,
        NTabletClient::TTabletId lockerTabletId,
        const TLockHunkStoreOptions& options),
        (path, tabletIndex, storeId, lockerTabletId, options))
    IMPLEMENT_METHOD(void, UnlockHunkStore, (
        const NYTree::TYPath& path,
        int tabletIndex,
        NTabletClient::TStoreId storeId,
        NTabletClient::TTabletId lockerTabletId,
        const TUnlockHunkStoreOptions& options),
        (path, tabletIndex, storeId, lockerTabletId, options))
    IMPLEMENT_METHOD(std::vector<TErrorOr<i64>>, GetOrderedTabletSafeTrimRowCount, (
        const std::vector<TGetOrderedTabletSafeTrimRowCountRequest>& requests,
        const TGetOrderedTabletSafeTrimRowCountOptions& options),
        (requests, options))

    IMPLEMENT_METHOD(void, IssueLease, (
        NHydra::TCellId cellId,
        NObjectClient::TObjectId leaseId,
        const TIssueLeaseOptions& options),
        (cellId, leaseId, options))
    IMPLEMENT_METHOD(void, RevokeLease, (
        NHydra::TCellId cellId,
        NObjectClient::TObjectId leaseId,
        bool force,
        const TRevokeLeaseOptions& options),
        (cellId, leaseId, force, options))

    IMPLEMENT_METHOD(void, ReferenceLease, (
        NHydra::TCellId cellId,
        NObjectClient::TObjectId leaseId,
        bool persistent,
        bool force,
        const TReferenceLeaseOptions& options),
        (cellId, leaseId, persistent, force, options))
    IMPLEMENT_METHOD(void, UnreferenceLease, (
        NHydra::TCellId cellId,
        NObjectClient::TObjectId leaseId,
        bool persistent,
        const TUnreferenceLeaseOptions& options),
        (cellId, leaseId, persistent, options))

    IMPLEMENT_METHOD(void, SetUserPassword, (
        const std::string& user,
        const std::string& currentPasswordSha256,
        const std::string& newPasswordSha256,
        const TSetUserPasswordOptions& options),
        (user, currentPasswordSha256, newPasswordSha256, options))
    IMPLEMENT_METHOD(TIssueTokenResult, IssueToken, (
        const std::string& user,
        const std::string& passwordSha256,
        const TIssueTokenOptions& options),
        (user, passwordSha256, options))
    IMPLEMENT_METHOD(TIssueTokenResult, IssueSpecificTemporaryToken, (
        const std::string& user,
        const std::string& token,
        const NYTree::IAttributeDictionaryPtr& attributes,
        const TIssueTemporaryTokenOptions& options),
        (user, token, attributes, options))
    IMPLEMENT_METHOD(TIssueTokenResult, IssueTemporaryToken, (
        const std::string& user,
        const NYTree::IAttributeDictionaryPtr& attributes,
        const TIssueTemporaryTokenOptions& options),
        (user, attributes, options))
    IMPLEMENT_METHOD(void, RefreshTemporaryToken, (
        const std::string& user,
        const std::string& token,
        const TRefreshTemporaryTokenOptions& options),
        (user, token, options))
    IMPLEMENT_METHOD(void, RevokeToken, (
        const std::string& user,
        const std::string& passwordSha256,
        const std::string& tokenSha256,
        const TRevokeTokenOptions& options),
        (user, passwordSha256, tokenSha256, options))
    IMPLEMENT_METHOD(TListUserTokensResult, ListUserTokens, (
        const std::string& user,
        const std::string& passwordSha256,
        const TListUserTokensOptions& options),
        (user, passwordSha256, options))

    IMPLEMENT_METHOD(NBundleControllerClient::TBundleConfigDescriptorPtr, GetBundleConfig, (
        const std::string& bundleName,
        const NBundleControllerClient::TGetBundleConfigOptions& options),
        (bundleName, options))
    IMPLEMENT_METHOD(void, SetBundleConfig, (
        const std::string& bundleName,
        const NBundleControllerClient::TBundleTargetConfigPtr& bundleConfig,
        const NBundleControllerClient::TSetBundleConfigOptions& options),
        (bundleName, bundleConfig, options))

    IMPLEMENT_METHOD(TGetPipelineSpecResult, GetPipelineSpec, (
        const NYPath::TYPath& pipelinePath,
        const TGetPipelineSpecOptions& options),
        (pipelinePath, options))
    IMPLEMENT_METHOD(TSetPipelineSpecResult, SetPipelineSpec, (
        const NYPath::TYPath& pipelinePath,
        const NYson::TYsonString& spec,
        const TSetPipelineSpecOptions& options),
        (pipelinePath, spec, options))
    IMPLEMENT_METHOD(TGetPipelineDynamicSpecResult, GetPipelineDynamicSpec, (
        const NYPath::TYPath& pipelinePath,
        const TGetPipelineDynamicSpecOptions& options),
        (pipelinePath, options))
    IMPLEMENT_METHOD(TSetPipelineDynamicSpecResult, SetPipelineDynamicSpec, (
        const NYPath::TYPath& pipelinePath,
        const NYson::TYsonString& spec,
        const TSetPipelineDynamicSpecOptions& options),
        (pipelinePath, spec, options))
    IMPLEMENT_METHOD(void, StartPipeline, (
        const NYPath::TYPath& pipelinePath,
        const TStartPipelineOptions& options),
        (pipelinePath, options))
    IMPLEMENT_METHOD(void, StopPipeline, (
        const NYPath::TYPath& pipelinePath,
        const TStopPipelineOptions& options),
        (pipelinePath, options))
    IMPLEMENT_METHOD(void, PausePipeline, (
        const NYPath::TYPath& pipelinePath,
        const TPausePipelineOptions& options),
        (pipelinePath, options))
    IMPLEMENT_METHOD(TPipelineState, GetPipelineState, (
        const NYPath::TYPath& pipelinePath,
        const TGetPipelineStateOptions& options),
        (pipelinePath, options))
    IMPLEMENT_METHOD(TGetFlowViewResult, GetFlowView, (
        const NYPath::TYPath& pipelinePath,
        const NYPath::TYPath& viewPath,
        const TGetFlowViewOptions& options),
        (pipelinePath, viewPath, options))
    IMPLEMENT_METHOD(TFlowExecuteResult, FlowExecute, (
        const NYPath::TYPath& pipelinePath,
        const std::string& command,
        const NYson::TYsonString& argument,
        const TFlowExecuteOptions& options),
        (pipelinePath, command, argument, options))

    IMPLEMENT_METHOD(TSignedShuffleHandlePtr, StartShuffle, (
        const std::string& account,
        int partitionCount,
        NObjectClient::TTransactionId parentTransactionId,
        const TStartShuffleOptions& options),
        (account, partitionCount, parentTransactionId, options))
    IMPLEMENT_METHOD(void, ForsakeChaosCoordinator, (
        NHydra::TCellId chaosCellId,
        NHydra::TCellId cordinatorCellId,
        const TForsakeChaosCoordinatorOptions& options),
        (chaosCellId, cordinatorCellId, options))
    IMPLEMENT_METHOD(void, ForsakeChaosShortcut, (
        NHydra::TCellId cordinatorCellId,
        NChaosClient::TChaosObjectId chaosObjectId,
        const TForsakeChaosShortcutOptions& options),
        (cordinatorCellId, chaosObjectId, options))
    IMPLEMENT_METHOD(void, RemoveChaosCellMailbox, (
        NHydra::TCellId chaosCellId,
        NHydra::TCellId destinationCellId,
        const TRemoveChaosCellMailboxOptions& options),
        (chaosCellId, destinationCellId, options))

    TFuture<IRowBatchReaderPtr> CreateShuffleReader(
        const TSignedShuffleHandlePtr& signedShuffleHandle,
        int partitionIndex,
        std::optional<std::pair<int, int>> logicalWriterIndexRange,
        const TShuffleReaderOptions& options) override;
    TFuture<IRowBatchWriterPtr> CreateShuffleWriter(
        const TSignedShuffleHandlePtr& signedShuffleHandle,
        const std::string& partitionColumn,
        std::optional<int> logicalWriterIndex,
        const TShuffleWriterOptions& options) override;


    IMPLEMENT_METHOD(TDistributedWriteSessionWithCookies, StartDistributedWriteSession, (
        const NYPath::TRichYPath& path,
        const TDistributedWriteSessionStartOptions& options),
        (path, options))
    IMPLEMENT_METHOD(void, PingDistributedWriteSession, (
        TSignedDistributedWriteSessionPtr session,
        const TDistributedWriteSessionPingOptions& options),
        (session, options))
    IMPLEMENT_METHOD(void, FinishDistributedWriteSession, (
        const TDistributedWriteSessionWithResults& sessionWithResults,
        const TDistributedWriteSessionFinishOptions& options),
        (sessionWithResults, options))
    TFuture<ITableFragmentWriterPtr> CreateTableFragmentWriter(
        const TSignedWriteFragmentCookiePtr& cookie,
        const TTableFragmentWriterOptions& options) override;

    IMPLEMENT_METHOD(TDistributedWriteFileSessionWithCookies, StartDistributedWriteFileSession, (
        const NYPath::TRichYPath& path,
        const TDistributedWriteFileSessionStartOptions& options),
        (path, options))
    IMPLEMENT_METHOD(void, PingDistributedWriteFileSession, (
        const TSignedDistributedWriteFileSessionPtr& session,
        const TDistributedWriteFileSessionPingOptions& options),
        (session, options))
    IMPLEMENT_METHOD(void, FinishDistributedWriteFileSession, (
        const TDistributedWriteFileSessionWithResults& sessionWithResults,
        const TDistributedWriteFileSessionFinishOptions& options),
        (sessionWithResults, options))
    IFileFragmentWriterPtr CreateFileFragmentWriter(
        const TSignedWriteFileFragmentCookiePtr& cookie,
        const TFileFragmentWriterOptions& options) override;

#undef DROP_BRACES
#undef IMPLEMENT_METHOD

private:
    friend class TTransaction;
    friend class TNodeConcatenator;
    friend class TReplicatedTableReplicaTypeHandler;
    friend class TReplicationCardTypeHandler;
    friend class TReplicationCardCollocationTypeHandler;
    friend class TChaosLeaseTypeHandler;
    friend class TChaosTableReplicaTypeHandler;
    friend class TSecondaryIndexTypeHandler;
    friend class TTableCollocationTypeHandler;
    friend class TTabletActionTypeHandler;
    friend class TChaosReplicatedTableTypeHandler;
    friend class TDefaultTypeHandler;

    const IConnectionPtr Connection_;
    const TClientOptions Options_;

    const NLogging::TLogger Logger;

    const NProfiling::TProfiler Profiler_;
    const TClientCounters Counters_;

    const std::vector<ITypeHandlerPtr> TypeHandlers_;

    const IMemoryUsageTrackerPtr HeavyRequestMemoryUsageTracker_;
    const NTableClient::TMemoryProviderMapByTagPtr MemoryProvider_ = New<NTableClient::TMemoryProviderMapByTag>();

    using TChannels = THashMap<NObjectClient::TCellTag, NRpc::IChannelPtr>;
    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, MasterChannelsLock_);
    TEnumIndexedArray<EMasterChannelKind, TChannels> MasterChannels_;
    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, CypressChannelsLock_);
    TEnumIndexedArray<EMasterChannelKind, TChannels> CypressChannels_;
    NRpc::IChannelPtr SchedulerChannel_;
    YT_DECLARE_SPIN_LOCK(TSpinLock, OperationsArchiveClientLock_);
    IClientPtr OperationsArchiveClient_;
    NNodeTrackerClient::INodeChannelFactoryPtr ChannelFactory_;
    NTransactionClient::TTransactionManagerPtr TransactionManager_;
    NRpc::IChannelPtr ChaosCacheChannel_;
    TLazyIntrusivePtr<NQueryClient::TFunctionImplCache> FunctionImplCache_;
    TLazyIntrusivePtr<NQueryClient::IFunctionRegistry> FunctionRegistry_;
    std::unique_ptr<NScheduler::TOperationServiceProxy> SchedulerOperationProxy_;
    std::unique_ptr<NBundleController::TBundleControllerServiceProxy> BundleControllerProxy_;

    struct TReplicaClient final
    {
        YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, Lock);
        NApi::NNative::IClientPtr Client;
        TFuture<NApi::NNative::IClientPtr> AsyncClient;

        bool IsTerminated() const;
    };

    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, ReplicaClientsLock_);
    THashMap<std::string, TIntrusivePtr<TReplicaClient>> ReplicaClients_;

    TChannels GetMasterChannels(EMasterChannelKind kind);
    NRpc::IChannelPtr FindMasterChannel(EMasterChannelKind kind, NObjectClient::TCellTag cellTag);
    TChannels GetCypressChannels(EMasterChannelKind kind);
    NRpc::IChannelPtr FindCypressChannel(EMasterChannelKind kind, NObjectClient::TCellTag cellTag);

    //! NB: Could throw in case of non-existing cell tag.
    void InitChannelsOrThrow(EMasterChannelKind kind, NObjectClient::TCellTag cellTag);

    NRpc::IChannelPtr WrapChannel(NRpc::IChannelPtr channel) const;
    NRpc::IChannelFactoryPtr WrapChannelFactory(NRpc::IChannelFactoryPtr factory) const;

    const IClientPtr& GetOperationsArchiveClient();

    template <class T>
    TFuture<T> Execute(
        TStringBuf commandName,
        const TTimeoutOptions& options,
        TCallback<T()> callback);

    void SetMutationId(
        const NRpc::IClientRequestPtr& request,
        const TMutatingOptions& options);
    NTransactionClient::TTransactionId GetTransactionId(
        const TTransactionalOptions& options,
        bool allowNullTransaction);
    void SetTransactionId(
        const NRpc::IClientRequestPtr& request,
        const TTransactionalOptions& options,
        bool allowNullTransaction);
    void SetSuppressAccessTracking(
        const NRpc::IClientRequestPtr& request,
        const TSuppressableAccessTrackingOptions& commandOptions);
    void SetCachingHeader(
        const NRpc::IClientRequestPtr& request,
        const TMasterReadOptions& options);
    void SetBalancingHeader(
        const NObjectClient::TObjectServiceProxy::TReqExecuteBatchPtr& request,
        const TMasterReadOptions& options);

    NObjectClient::TObjectServiceProxy CreateObjectServiceReadProxy(
        const TMasterReadOptions& options,
        NObjectClient::TCellTag cellTag = NObjectClient::PrimaryMasterCellTagSentinel);
    NObjectClient::TObjectServiceProxy CreateObjectServiceWriteProxy(
        NObjectClient::TCellTag cellTag = NObjectClient::PrimaryMasterCellTagSentinel);

    NChunkClient::TChunkServiceProxy CreateChunkServiceWriteProxy(
        NObjectClient::TCellTag cellTag = NObjectClient::PrimaryMasterCellTagSentinel);

    NRpc::IChannelPtr GetReadCellChannelOrThrow(NObjectClient::TCellId cellId);
    NRpc::IChannelPtr GetReadCellChannelOrThrow(const NHiveClient::TCellDescriptor& cellDescriptor);
    NRpc::IChannelPtr GetHydraAdminChannelOrThrow(NObjectClient::TCellId cellId);
    NHiveClient::TConstCellDescriptorPtr GetCellDescriptorOrThrow(NObjectClient::TCellId cellId);
    std::vector<std::string> GetCellAddressesOrThrow(NObjectClient::TCellId cellId);

    NApi::IClientPtr CreateRootClient();

    void ValidateSuperuserPermissions();
    void ValidatePermissionsWithAcn(
        NSecurityClient::EAccessControlObject accessControlObject,
        NYTree::EPermission permission);

    NObjectClient::TObjectId CreateObjectImpl(
        NObjectClient::EObjectType type,
        NObjectClient::TCellTag cellTag,
        const NYTree::IAttributeDictionary& attributes,
        const TCreateObjectOptions& options);
    NCypressClient::TNodeId CreateNodeImpl(
        NCypressClient::EObjectType type,
        const NYPath::TYPath& path,
        const NYTree::IAttributeDictionary& attributes,
        const TCreateNodeOptions& options);

    using TEncoderWithMapping = std::function<std::vector<TSharedRef>(
        const NTableClient::TColumnFilter&,
        const std::vector<NTableClient::TUnversionedRow>&)>;
    TEncoderWithMapping GetLookupRowsEncoder() const;

    using TDecoderWithMapping = std::function<NTableClient::TTypeErasedRow(
        const NTableClient::TSchemaData&,
        NTableClient::IWireProtocolReader*)>;
    TDecoderWithMapping GetLookupRowsDecoder() const;

    struct TReplicaFallbackInfo
    {
        NApi::IClientPtr Client;
        std::string ClusterName;
        NYPath::TYPath Path;
        NTabletClient::TTableReplicaId ReplicaId;
        NTableClient::TTableSchemaPtr OriginalTableSchema;
    };

    TReplicaFallbackInfo GetReplicaFallbackInfo(
        const TTableReplicaInfoPtrList& replicas);

    template <class TResult>
    using TReplicaFallbackHandler = std::function<TFuture<TResult>(
        const TReplicaFallbackInfo& replicaFallbackInfo)>;

    template <class IRowset, class TRow>
    TLookupRowsResult<IRowset> DoLookupRowsOnce(
        const NYPath::TYPath& path,
        const NTableClient::TNameTablePtr& nameTable,
        const TSharedRange<NTableClient::TLegacyKey>& keys,
        const TLookupRowsOptionsBase& options,
        const NYson::TYsonString& retentionConfig,
        TEncoderWithMapping encoderWithMapping,
        TDecoderWithMapping decoderWithMapping,
        TReplicaFallbackHandler<TLookupRowsResult<IRowset>> replicaFallbackHandler);

    NApi::IClientPtr GetOrCreateReplicaClient(const std::string& clusterName);

    TDuration CheckPermissionsForQuery(
        const NQueryClient::TPlanFragment& fragment,
        const TSelectRowsOptions& options,
        const NTabletClient::ITableMountCachePtr& tableMountCache);

    TSelectRowsResult DoSelectRowsOnce(
        const std::string& queryString,
        const TSelectRowsOptions& options);

    std::vector<NTabletClient::TTableReplicaId> DoGetInSyncReplicas(
        const NYPath::TYPath& path,
        bool allKeys,
        const NTableClient::TNameTablePtr& nameTable,
        const TSharedRange<NTableClient::TLegacyKey>& keys,
        const TGetInSyncReplicasOptions& options);

    //
    // Dynamic tables
    //

    std::vector<TTabletInfo> GetTabletInfosByTabletIds(
        const NYPath::TYPath& path,
        const std::vector<NTabletClient::TTabletId>& tabletIds,
        const TGetTabletInfosOptions& options);

    std::vector<TTabletInfo> GetTabletInfosImpl(
        const NTabletClient::TTableMountInfoPtr& tableInfo,
        const std::vector<int>& tabletIndexes,
        const TGetTabletInfosOptions& options);
    std::vector<TTabletInfo> DoGetTabletInfosImpl(
        const NTabletClient::TTableMountInfoPtr& tableInfo,
        const std::vector<int>& tabletIndexes,
        const TGetTabletInfosOptions& options);

    template <CTwoPhaseTableRequest TRequest>
    void ExecuteTabletServiceRequest(
        const NYPath::TYPath& path,
        TStringBuf action,
        TRequest request,
        const TMutatingOptions& options,
        const TExecuteTabletServiceRequestOptions& executeOptions = {});

    NTabletClient::NProto::TReqReshard MakeReshardRequest(
        const TReshardTableOptions& options);

    std::vector<NTableClient::TLegacyOwningKey> PickUniformPivotKeys(
        const NYPath::TYPath& path,
        int tabletCount);

    friend class TClusterBackupSession;
    friend class TBackupSession;

    std::vector<NTabletClient::TTableReplicaId> GetReplicatedTableInSyncReplicas(
        const NTabletClient::TTableMountInfoPtr& tableInfo,
        const NTableClient::TNameTablePtr& nameTable,
        const TSharedRange<NTableClient::TLegacyKey>& keys,
        bool allKeys,
        const TGetInSyncReplicasOptions& options);

    //
    // Queues
    //

    TPullQueueResult DoPullQueueImpl(
        const NYPath::TRichYPath& queuePath,
        i64 offset,
        int partitionIndex,
        const NQueueClient::TQueueRowBatchReadOptions& rowBatchReadOptions,
        const TPullQueueOptions& options,
        bool checkPermissions);

    TPullQueueResult DoPullQueueImplOnce(
        const NYPath::TRichYPath& queuePath,
        i64 offset,
        int partitionIndex,
        const NQueueClient::TQueueRowBatchReadOptions& rowBatchReadOptions,
        const TPullQueueOptions& options,
        bool checkPermissions);

    struct TPullQueueRowsetResult
    {
        IUnversionedRowsetPtr Rowset;
        std::optional<bool> ResponseSizeLimitReached;
    };

    TPullQueueRowsetResult DoPullQueueViaSelectRows(
        const NYPath::TRichYPath& queuePath,
        i64 offset,
        int partitionIndex,
        const NQueueClient::TQueueRowBatchReadOptions& rowBatchReadOptions,
        const TPullQueueOptions& options);

    TPullQueueRowsetResult DoPullQueueViaTabletNodeApi(
        const NYPath::TRichYPath& queuePath,
        i64 offset,
        int partitionIndex,
        const NQueueClient::TQueueRowBatchReadOptions& rowBatchReadOptions,
        const TPullQueueOptions& options,
        bool checkPermissions);

    //
    // Chaos
    //

    NRpc::IChannelPtr GetChaosChannelByCellId(
        NObjectClient::TCellId cellId,
        NHydra::EPeerKind peerKind = NHydra::EPeerKind::Leader);
    NRpc::IChannelPtr GetChaosChannelByCellTag(
        NObjectClient::TCellTag cellTag,
        NHydra::EPeerKind peerKind = NHydra::EPeerKind::Leader);
    NRpc::IChannelPtr GetChaosChannelByObjectIdOrThrow(
        NChaosClient::TChaosObjectId chaosObjectId,
        NHydra::EPeerKind peerKind = NHydra::EPeerKind::Leader);

    //
    // Cypress
    //

    template <class TOptions>
    NCypressClient::TNodeId DoCloneNode(
        const NYPath::TYPath& srcPath,
        const NYPath::TYPath& dstPath,
        const TOptions& options);

    //
    // File cache
    //

    void SetTouchedAttribute(
        const NYPath::TYPath& destination,
        const TPrerequisiteOptions& options = TPrerequisiteOptions(),
        NTransactionClient::TTransactionId transactionId = {});
    TPutFileToCacheResult DoAttemptPutFileToCache(
        const NYPath::TYPath& path,
        const std::string& expectedMD5,
        const TPutFileToCacheOptions& options,
        NLogging::TLogger logger);

    //
    // Security
    //

    TCheckPermissionResult CheckPermissionImpl(
        const NYPath::TYPath& path,
        NYTree::EPermission permission,
        const TCheckPermissionOptions& options = {});
    void ValidatePermissionImpl(
        const NYPath::TYPath& path,
        NYTree::EPermission permission,
        const TCheckPermissionOptions& options = {});
    void MaybeValidateExternalObjectPermission(
        const NYPath::TYPath& path,
        NYTree::EPermission permission,
        const TCheckPermissionOptions& options = {});
    NYPath::TYPath GetReplicaTablePath(
        NTabletClient::TTableReplicaId replicaId);
    void ValidateTableReplicaPermission(
        NTabletClient::TTableReplicaId replicaId,
        NYTree::EPermission permission,
        const TCheckPermissionOptions& options = {});

    //
    // Operation info
    //

    std::optional<int> TryGetOperationsArchiveVersion();

    struct TGetOperationFromCypressResult
    {
        std::optional<TOperation> Operation;
        TInstant NodeModificationTime;
    };

    TGetOperationFromCypressResult DoGetOperationFromCypress(
        NScheduler::TOperationId operationId,
        const TGetOperationOptions& options);
    std::optional<TOperation> DoGetOperationFromArchive(
        NScheduler::TOperationId operationId,
        TInstant deadline,
        const TGetOperationOptions& options);
    TOperation DoGetOperationImpl(
        NScheduler::TOperationId operationId,
        TInstant deadline,
        const TGetOperationOptions& options);

    NScheduler::TOperationId ParseOperationIdOrAlias(
        const NScheduler::TOperationIdOrAlias& operationIdOrAlias,
        const TMasterReadOptions& options,
        TInstant deadline);

    NScheduler::TOperationId ResolveOperationAlias(
        const std::string& alias,
        const TMasterReadOptions& options,
        TInstant deadline);

    // Searches in Cypress for operations satisfying given filters.
    // Adds found operations to |idToOperation| map.
    // The operations are returned with requested fields plus necessarily "start_time" and "id".
    void DoListOperationsFromCypress(
        TListOperationsCountingFilter& countingFilter,
        const TListOperationsOptions& options,
        const TListOperationsContextPtr& context,
        THashMap<NScheduler::TOperationId, TOperation>* idToOperation,
        const NLogging::TLogger& Logger);

    THashMap<NScheduler::TOperationId, TOperation> LookupOperationsInArchiveTyped(
        const std::vector<NScheduler::TOperationId>& ids,
        const THashSet<std::string>& attributes,
        std::optional<TDuration> timeout,
        const NLogging::TLogger& Logger);

    // Searches in archive for operations satisfying given filters.
    // Returns operations with requested fields plus necessarily "start_time" and "id".
    THashMap<NScheduler::TOperationId, TOperation> DoListOperationsFromArchive(
        TInstant deadline,
        TListOperationsCountingFilter& countingFilter,
        const TListOperationsOptions& options,
        const TListOperationsContextPtr& context,
        int archiveVersion,
        const NLogging::TLogger& Logger);

    //
    // Job artifacts and info
    //

    // Get job node descriptor from scheduler and check that user has |requiredPermissions|
    // for accessing the corresponding operation.
    TErrorOr<NNodeTrackerClient::TNodeDescriptor> TryGetJobNodeDescriptor(
        NScheduler::TJobId jobId,
        NYTree::EPermissionSet requiredPermissions);

    TErrorOr<NRpc::IChannelPtr> TryCreateChannelToJobNode(
        NScheduler::TOperationId operationId,
        NScheduler::TJobId jobId,
        NYTree::EPermissionSet requiredPermissions);

    TErrorOr<NControllerAgent::NProto::TJobSpec> TryFetchJobSpecFromJobNode(
        NScheduler::TJobId jobId,
        NRpc::IChannelPtr nodeChannel);
    // Fetch job spec from node and check that user has |requiredPermissions|
    // for accessing the corresponding operation.
    TErrorOr<NControllerAgent::NProto::TJobSpec> TryFetchJobSpecFromJobNode(
        NScheduler::TJobId jobId,
        NYTree::EPermissionSet requiredPermissions);

    // Returns zero id if operation is missing in corresponding table.
    NScheduler::TOperationId TryGetOperationId(NScheduler::TJobId jobId);

    void UpdateJobTracesWithJobState(
        NScheduler::TOperationId operationId,
        NScheduler::TJobId jobId,
        std::vector<TJobTraceMeta>* jobTraces);

    void ValidateOperationAccess(
        NScheduler::TJobId jobId,
        const NControllerAgent::NProto::TJobSpec& jobSpec,
        NYTree::EPermissionSet permissions);
    void ValidateOperationAccess(
        NScheduler::TOperationId operationId,
        NScheduler::TJobId jobId,
        NYTree::EPermissionSet permissions,
        bool ignoreMissingOperation = true);
    void ValidateOperationAccess(
        NScheduler::TOperationId operationId,
        const TOperation& operation,
        NScheduler::TJobId jobId,
        NYTree::EPermissionSet permissions);
    void ValidateOperationAccess(
        NScheduler::TOperationId operationId,
        NScheduler::TJobId jobId,
        NScheduler::TAccessControlRule accessControlRule,
        NYTree::EPermissionSet permissions);


    NControllerAgent::NProto::TJobSpec FetchJobSpecFromArchive(
        NScheduler::TJobId jobId);
    // Tries to fetch job spec from both node and job archive and checks
    // that user has |requiredPermissions| for accessing the corresponding operation.
    // Throws if spec could not be fetched.
    NControllerAgent::NProto::TJobSpec FetchJobSpec(
        NScheduler::TJobId jobId,
        NApi::EJobSpecSource specSource,
        NYTree::EPermissionSet requiredPermissions);

    std::optional<TGetJobStderrResponse> DoGetUserJobStderrFromNode(
        NScheduler::TOperationId operationId,
        NScheduler::TJobId jobId,
        const TGetJobStderrOptions& options);
    TSharedRef DoGetJobStderrFromArchive(
        NScheduler::TOperationId operationId,
        NScheduler::TJobId jobId,
        TInstant deadline,
        EJobStderrType stderrType);

    TSharedRef DoGetJobFailContextFromNode(
        NScheduler::TOperationId operationId,
        NScheduler::TJobId jobId);
    TSharedRef DoGetJobFailContextFromArchive(
        NScheduler::TOperationId operationId,
        NScheduler::TJobId jobId);

    // Get statistics for jobs.
    TFuture<TListJobsStatistics> ListJobsStatisticsFromArchiveAsync(
        int archiveVersion,
        NScheduler::TOperationId operationId,
        TInstant deadline,
        const TListJobsOptions& options);

    void AddSelectExpressions(
        NQueryClient::TQueryBuilder* builder,
        const THashSet<std::string>& attributes,
        int archiveVersion);

    TFuture<std::vector<TJobTraceMeta>> DoListJobTracesFromArchive(
        int archiveVersion,
        NScheduler::TOperationId operationId,
        NScheduler::TJobId jobId,
        TInstant deadline,
        const TListJobTracesOptions& options);

    // Retrieve:
    // 1) Filtered finished jobs (with limit).
    // 2) All (non-filtered and without limit) in-progress jobs.
    TFuture<std::vector<TJob>> DoListJobsFromArchiveAsync(
        int archiveVersion,
        NScheduler::TOperationId operationId,
        TInstant deadline,
        const TListJobsOptions& options,
        const THashSet<std::string>& attributes);

    TFuture<TListJobsFromControllerAgentResult> DoListJobsFromControllerAgentAsync(
        NScheduler::TOperationId operationId,
        const std::optional<std::string>& controllerAgentAddress,
        TInstant deadline,
        const TListJobsOptions& options,
        const THashSet<std::string>& attributes);

    std::optional<TJob> DoGetJobFromArchive(
        int archiveVersion,
        NScheduler::TOperationId operationId,
        NScheduler::TJobId jobId,
        TInstant deadline,
        const THashSet<std::string>& attributes);

    std::optional<TJob> DoGetJobFromControllerAgent(
        NScheduler::TOperationId operationId,
        NScheduler::TJobId jobId,
        TInstant deadline,
        const THashSet<std::string>& attributes);

    NJobProberClient::TJobProberServiceProxy CreateNodeJobProberServiceProxy(
        NRpc::IChannelPtr nodeChannel);

    //
    // Administration
    //

    void SyncCellsIfNeeded(const std::vector<NObjectClient::TCellId>& cellIds);

    //
    // Internal
    //

    void DoToggleHunkStoreLock(
        const NYTree::TYPath& path,
        int tabletIndex,
        NTabletClient::TStoreId storeId,
        NTabletClient::TTabletId lockerTabletId,
        bool lock,
        const TTimeoutOptions& options);

    //
    // Authentication
    //

    TIssueTokenResult DoIssueTokenImpl(
        const std::string& user,
        const std::string& token,
        const NYTree::IAttributeDictionaryPtr& attributes,
        const TIssueTokenOptions& options);

    //! Checks whether authenticated user can execute
    //! authentication-related commands affecting |user|.
    //! Always allows execution for superusers.
    //! Allows execution if |user| coincides with authenticated user
    //! and valid password is provided.
    //! Always denies execution for other users.
    void ValidateAuthenticationCommandPermissions(
        TStringBuf action,
        const std::string& user,
        const std::string& passwordSha256,
        const TTimeoutOptions& options);

    //
    // Flow
    //

    struct TPipelineLeaderDescriptor
    {
        std::string Address;
        NObjectClient::TObjectId PipelineObjectId;
        std::optional<std::string> CertificatePem;
    };

    TPipelineLeaderDescriptor DiscoverPipelineControllerLeader(const NYPath::TYPath& pipelinePath);

    NFlow::NController::TControllerServiceProxy CreatePipelineControllerLeaderProxy(
        const TPipelineLeaderDescriptor& descriptor);

    void ValidatePipelinePermission(const NYPath::TYPath& pipelinePath, NYTree::EPermission permission);
};

DEFINE_REFCOUNTED_TYPE(TClient)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NApi::NNative
