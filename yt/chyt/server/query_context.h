#pragma once

#include "private.h"

#include "cluster_nodes.h"
#include "cypress_object_repository.h"
#include "object_lock.h"
#include "query_progress.h"
#include "secondary_query_input_puller.h"

#include <yt/yt/ytlib/api/native/client_cache.h>

#include <yt/yt/ytlib/chunk_client/helpers.h>

#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/client/table_client/row_buffer.h>

#include <yt/yt/core/concurrency/public.h>

#include <yt/yt/client/hydra/public.h>

#include <yt/yt/core/ytree/public.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/misc/statistics.h>

#include <library/cpp/yt/system/rw_spin_lock.h>
#include <library/cpp/yt/system/spin_lock.h>

#include <Interpreters/Context.h>
#include <Interpreters/Session.h>

namespace NYT::NClickHouseServer {

////////////////////////////////////////////////////////////////////////////////

//! Context for select query.
struct TStorageContext
    : public TRefCounted
{
    int Index = -1;
    TQueryContext* QueryContext;
    TQuerySettingsPtr Settings;
    NLogging::TLogger Logger;

    TStorageContext(int index, DB::ContextPtr context, TQueryContext* queryContext);

    ~TStorageContext();
};

DEFINE_REFCOUNTED_TYPE(TStorageContext)

////////////////////////////////////////////////////////////////////////////////

DB::ContextMutablePtr PrepareContextForQuery(
    std::shared_ptr<DB::Session> session,
    const std::string& dataBaseUser,
    TDuration timeout,
    THost* host,
    std::string traceContextRoot,
    NTransactionClient::TTransactionId parentTransactionId = {});

////////////////////////////////////////////////////////////////////////////////

//! Context for whole query. Shared by all select queries from YT tables in query
//! (including subqueries).
class TQueryContext
    : public TRefCounted
{
public:
    NLogging::TLogger Logger;
    const std::string User;

    const NTracing::TTraceContextPtr TraceContext;
    const TQueryId QueryId;
    const EQueryKind QueryKind;
    THost* const Host;
    TString Query;
    std::string CurrentUser;
    std::string CurrentAddress;
    std::string InitialUser;
    std::string InitialAddress;
    std::string InitialQueryId;
    std::optional<TQueryId> ParentQueryId;
    //! Text of the initial query. Used for better debugging.
    std::optional<TString> InitialQuery;
    EInterface Interface;
    std::optional<TString> HttpUserAgent;
    std::optional<TString> DataLensRequestId;
    std::optional<TString> YqlOperationId;

    // Transactionality
    //! Id of an external transaction passed in as a query parameter.
    NTransactionClient::TTransactionId ParentTransactionId;
    //! ReadTransactionId is the id of the query transaction in which snapshot locks are taken.
    NTransactionClient::TTransactionId ReadTransactionId;
    //! Acquired snapshot locks under a read transaction.
    //! For fully consistent read under the transaction a node id from the lock should be used instead of a node path.
    //! Can contain an empty TObjectLock object if the lock is acquired asynchronously.
    THashMap<NYPath::TYPath, TObjectLock> SnapshotLocks;
    //! Independent read transactions and snapshot locks for explicitly addressed remote clusters.
    THashMap<std::string, NTransactionClient::TTransactionId> RemoteReadTransactionIds;
    THashMap<std::string, THashMap<NYPath::TYPath, TObjectLock>> RemoteSnapshotLocks;
    //! DynamicTableReadTimestamp is used for dynamic tables if snapshot locks are taken.
    NTransactionClient::TTimestamp DynamicTableReadTimestamp = NTransactionClient::AsyncLastCommittedTimestamp;
    //! Dynamic table read timestamps belong to their respective remote clusters.
    THashMap<std::string, NTransactionClient::TTimestamp> RemoteDynamicTableReadTimestamps;
    //! WriteTransactionId is the id of the query transaction in which all write operations should be performed.
    NTransactionClient::TTransactionId WriteTransactionId;
    //! CreatedTablePath is the path of the table created in write transaction.
    std::optional<NYPath::TYPath> CreatedTablePath;

    //! InterpreterDropQuery performs a basic check for matching the type of the object and the type of the query (table/dictionary).
    //! However, there is a chance that after checking, but before the actual call of YtDatabase::dropTable,
    //! the object was deleted, and we may unexpectedly delete an object of a different type.
    //! For this reason, LastResolvedCliqueObject stores the identity and revision of the clique object
    //! that was resolved last within the current query.
    //! It helps consistently resolve storage in YtDatabase::dropTable call.
    std::optional<TRepositoryObjectDescriptor> LastResolvedCliqueObject;

    //! if |true|, query registry should keep QueryFinishInfo after the query context is destroyed.
    //! Invoker affinity: query registry invoker.
    bool KeepQueryFinishInfo = true;

    //! Level of the query in an execution tree.
    int QueryDepth = 0;

    //! Number of write sinks created for insert query.
    std::atomic<int> WriteSinkCount = 0;

    NTableClient::TRowBufferPtr RowBuffer;

    //! Settings that are received as modification of clique speclet with session level changes
    //! specified via SET queries or request params.
    //! Does not include changes from the SETTINGS clause
    //! because construction of TQueryContext happens before query execution.
    TQuerySettingsPtr SessionSettings;

    TQueryContext(
        THost* host,
        DB::ContextPtr context,
        TQueryId queryId,
        NTracing::TTraceContextPtr traceContext,
        std::optional<TString> dataLensRequestId = std::nullopt,
        std::optional<TString> yqlOperationId = std::nullopt,
        const TSecondaryQueryHeaderPtr& secondaryQueryHeader = nullptr,
        std::vector<std::pair<TString, TString>> httpHeaders = {},
        std::vector<TQueryId> additionalQueryIds = {});

    ~TQueryContext();

    // TODO(dakovalkov): Try to eliminate this.
    //! Create fake query context.
    //! Fake context is used only to fetch tables in dictionary source
    //! because real query context is not available through ClickHouse interface.
    //! Fake context initializes only fields which are used in fetching tables.
    //! Fake context has QueryKind = EQueryKind::NoQuery.
    static TQueryContextPtr CreateFake(THost* host, NApi::NNative::IClientPtr client);

    const NApi::NNative::IClientPtr& Client() const;
    NApi::NNative::IClientPtr Client(const std::optional<std::string>& cluster) const;

    NTransactionClient::TTransactionId GetReadTransactionId(
        const std::optional<std::string>& cluster) const;
    NTransactionClient::TTimestamp GetDynamicTableReadTimestamp(
        const std::optional<std::string>& cluster) const;

    TQuerySettingsPtr GetContextSettings(DB::ContextPtr context) const;

    void MoveToPhase(EQueryPhase phase);

    EQueryPhase GetQueryPhase() const;

    // TODO(dakovalkov): Move here logic from destructor?
    void Finish();

    TInstant GetStartTime() const;
    TInstant GetFinishTime() const;

    TStorageContext* FindStorageContext(const DB::IStorage* storage);
    TStorageContext* GetOrRegisterStorageContext(const DB::IStorage* storage, DB::ContextPtr context);

    const TClusterNodes& GetClusterNodesSnapshot();

    std::vector<TErrorOr<NYTree::IAttributeDictionaryPtr>> GetObjectAttributesSnapshot(
        const std::vector<NYPath::TYPath>& paths);
    std::vector<TErrorOr<NYTree::IAttributeDictionaryPtr>> GetObjectAttributesSnapshot(
        const std::vector<NYPath::TYPath>& paths,
        const std::string& cluster);
    void DeleteObjectAttributesFromSnapshot(const std::vector<NYPath::TYPath>& paths);

    // Transactionality

    void InitializeQueryWriteTransaction();
    NApi::ITransactionPtr GetOrStartDynamicTableWriteTransaction();
    void CommitWriteTransaction();

    //! If the transaction is created asynchronously, waits for its future and
    //! fills ReadTransactionId and DynamicTableReadTimestamp fields.
    void SaveQueryReadTransaction();
    //! Try to get node id from PathToNodeId, return path on failure.
    //! Node id format is "#<node_id>".
    NYPath::TYPath GetNodeIdOrPath(const NYPath::TYPath& path) const;
    NYPath::TYPath GetNodeIdOrPath(
        const NYPath::TYPath& path,
        const std::string& cluster) const;

    //! Synchronously acquire snapshot locks on given paths under the read transaction.
    void AcquireSnapshotLocks(const std::vector<NYPath::TYPath>& paths);
    std::vector<TError> TryAcquireSnapshotLocks(const std::vector<NYPath::TYPath>& paths);
    void AcquireSnapshotLocks(
        const std::vector<NYPath::TYPath>& paths,
        const std::string& cluster);
    std::vector<TError> TryAcquireSnapshotLocks(
        const std::vector<NYPath::TYPath>& paths,
        const std::string& cluster);

    // QueryLog

    void AddStatisticsSample(const NStatisticPath::TStatisticPath& path, i64 sample);
    void MergeStatistics(const TStatistics& statistics);
    template <class T>
    void SetRuntimeVariable(const TString& key, const T& value);
    void MergeRuntimeVariables(const NYTree::IAttributeDictionaryPtr& variables);
    NYTree::IMapNodePtr ForkRuntimeVarialbes() const;
    void AddSecondaryQueryId(TQueryId id, DB::UInt64 totalRows = 0, DB::UInt64 totalBytes = 0);
    std::vector<TQueryId> GetAdditionalQueryIds();

    class TStatisticsTimerGuard;
    TStatisticsTimerGuard CreateStatisticsTimerGuard(NStatisticPath::TStatisticPath path);

    TQueryFinishInfo GetQueryFinishInfo();

    void OnProgress(const DB::Progress& progress);
    void OnSecondaryProgress(TQueryId id, const DB::ReadProgress& progress);
    void OnSecondaryFinish(TQueryId id);

    TQueryProgressValues GetQueryProgress() const;

    void SetReadTaskCallback(DB::ReadTaskCallback readTaskCallback);
    void RegisterOperandReadTasks(int operandIndex, std::vector<TSecondaryQueryReadDescriptors>&& initialTasks);
    TCallback<TFuture<TSecondaryQueryReadDescriptors>()> GetOperandReadTaskCallback(int operandIndex) const;

public:
    //! A guard that automatically adds elapsed time to query statistics in destructor.
    class TStatisticsTimerGuard
    {
    public:
        explicit TStatisticsTimerGuard(NStatisticPath::TStatisticPath path, TWeakPtr<TQueryContext> queryContext);

        TStatisticsTimerGuard(const TStatisticsTimerGuard& other) = delete;
        TStatisticsTimerGuard& operator=(const TStatisticsTimerGuard& other) = delete;

        ~TStatisticsTimerGuard();
    private:
        NStatisticPath::TStatisticPath Path_;
        TWeakPtr<TQueryContext> QueryContext_;
        NProfiling::TWallTimer Timer_;
    };

private:
    TInstant StartTime_;
    TInstant FinishTime_;

    //! Snapshot of the cluster nodes to avoid races.
    //! Access through GetClusterNodesSnapshot.
    std::optional<TClusterNodes> ClusterNodesSnapshot_;
    //! Snapshot of the object attributes. Saving it here has several purposes:
    //! 1) Every part of the query always sees the same object attributes (avoiding races).
    //! 2) It acts like a per-query cache to avoid many master request when per-clique cache is disabled.
    THashMap<NYPath::TYPath, TErrorOr<NYTree::IAttributeDictionaryPtr>> ObjectAttributesSnapshot_;

    YT_DECLARE_SPIN_LOCK(TSpinLock, PhaseLock_);
    std::atomic<EQueryPhase> QueryPhase_ {EQueryPhase::Start};
    TInstant LastPhaseTime_;
    TString PhaseDebugString_ = ToString(EQueryPhase::Start);

    YT_DECLARE_SPIN_LOCK(TSpinLock, QueryLogLock_);
    //! CHYT-specific query statistics.
    TStatistics Statistics_;
    NYTree::IAttributeDictionaryPtr RuntimeVariables_ = NYTree::CreateEphemeralAttributes();
    std::vector<TQueryId> SecondaryQueryIds_;
    std::vector<TQueryId> AdditionalQueryIds_;
    std::vector<std::pair<TString, TString>> HttpHeaders_;

    TQueryProgress Progress_;

    //! Spinlock controlling lazy client creation.
    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, ClientLock_);
    //! Native client for the user that initiated the query. Created on first use.
    mutable NApi::NNative::IClientPtr Client_;
    mutable THashSet<std::string> RemoteClusters_;
    mutable THashMap<std::string, NApi::NNative::IClientPtr> RemoteClients_;

    void RegisterRemoteCluster(const std::string& cluster) const;

    //! Spinlock controlling select query context map.
    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, StorageToStorageContextLock_);
    THashMap<const DB::IStorage*, TStorageContextPtr> StorageToStorageContext_;

    // Transactionality

    //! InitialQueryReadTransaction and InitialQueryWriteTransaction are initialized
    //! only on the initiator to ping the transactions during the query execution.
    NApi::NNative::ITransactionPtr InitialQueryReadTransaction_;
    THashMap<std::string, NApi::NNative::ITransactionPtr> InitialRemoteReadTransactions_;
    NApi::NNative::ITransactionPtr InitialQueryWriteTransaction_;
    NApi::ITransactionPtr DynamicTableWriteTransaction_;

    struct TTransactionWithTimestamp
    {
        NApi::NNative::ITransactionPtr Transaction;
        NTransactionClient::TTimestamp Timestamp;
    };
    TFuture<TTransactionWithTimestamp> ReadTransactionFuture_;

    void EnsureRemoteReadTransaction(const std::string& cluster);

    THashMap<std::string, THashMap<NYPath::TYPath, TErrorOr<NYTree::IAttributeDictionaryPtr>>>
        RemoteObjectAttributesSnapshots_;

    TSecondaryQueryReadTaskPullerPtr ReadTaskPuller_;

    void ReleaseRemoteResources();

    void InitializeQueryReadTransactionFuture();

    //! Constructs fake query context.
    //! It's private to avoid creating it accidently.
    TQueryContext(THost* host, NApi::NNative::IClientPtr client);

    //! Fetch table attributes from master asynchronously.
    TFuture<std::vector<TErrorOr<NYTree::IAttributeDictionaryPtr>>> FetchTableAttributesAsync(
        const std::vector<NYPath::TYPath>& paths,
        NTransactionClient::TTransactionId transactionId);

    //! Fetch table attributes from master synchronously.
    std::vector<TErrorOr<NYTree::IAttributeDictionaryPtr>> FetchTableAttributes(
        const std::vector<NYPath::TYPath>& paths,
        NTransactionClient::TTransactionId transactionId);

    TFuture<std::vector<TErrorOr<TObjectLock>>> DoAcquireSnapshotLocks(
        const std::vector<NYPath::TYPath>& paths);

    void LockAndFetchAttributesSync(std::vector<NYTree::TYPath> pathsToFetch);
    void LockAndFetchAttributesBestEffort(std::vector<NYTree::TYPath> pathsToFetch);
    void AddAttributesToSnapshot(
        NYTree::TYPath path,
        TErrorOr<NYTree::IAttributeDictionaryPtr> attributes,
        TErrorOr<EPreliminaryCheckPermissionResult> preliminaryCheckPermissionResult);
    void AddAttributesToSnapshot(
        std::vector<NYTree::TYPath>&& paths,
        std::vector<TErrorOr<NYTree::IAttributeDictionaryPtr>>&& attributes,
        std::vector<TErrorOr<EPreliminaryCheckPermissionResult>>&& preliminaryCheckPermissionResults);

    DECLARE_NEW_FRIEND()
};

DEFINE_REFCOUNTED_TYPE(TQueryContext)

void Serialize(const TQueryContext& queryContext, NYson::IYsonConsumer* consumer, const DB::QueryStatusInfo* queryStatusInfo);

////////////////////////////////////////////////////////////////////////////////

void SetupHostContext(
    THost* host,
    DB::ContextMutablePtr context,
    TQueryId queryId,
    NTracing::TTraceContextPtr traceContext,
    std::optional<TString> dataLensRequestId = std::nullopt,
    std::optional<TString> yqlOperationId = std::nullopt,
    const TSecondaryQueryHeaderPtr& secondaryQueryHeader = nullptr,
    std::vector<std::pair<TString, TString>> httpHeaders = {},
    std::vector<TQueryId> additionalQueryIds = {});

TQueryContext* GetQueryContext(DB::ContextPtr context);

NLogging::TLogger GetLogger(DB::ContextPtr context);

void InvalidateCache(
    TQueryContext* queryContext,
    std::vector<std::pair<NYPath::TYPath, NHydra::TRevision>> paths,
    std::optional<EInvalidateCacheMode> invalidateMode = std::nullopt);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer

#define QUERY_CONTEXT_INL_H_
#include "query_context-inl.h"
#undef QUERY_CONTEXT_INL_H_
