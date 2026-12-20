#include "query_context.h"

#include "helpers.h"
#include "host.h"
#include "query_finish_info.h"
#include "query_registry.h"
#include "secondary_query_header.h"

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/connection.h>
#include <yt/yt/ytlib/api/native/rpc_helpers.h>
#include <yt/yt/ytlib/api/native/transaction.h>

#include <yt/yt/ytlib/chunk_client/data_slice_descriptor.h>

#include <yt/yt/ytlib/cypress_client/batch_attribute_fetcher.h>
#include <yt/yt/ytlib/cypress_client/cypress_ypath_proxy.h>
#include <yt/yt/ytlib/cypress_client/rpc_helpers.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/ytlib/security_client/permission_cache.h>

#include <yt/yt/client/table_client/row_buffer.h>

#include <yt/yt/client/transaction_client/timestamp_provider.h>

#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/core/concurrency/scheduler.h>

#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>

#include <Common/Exception.h>

#include <util/generic/algorithm.h>

#include <thread>

namespace DB::Setting {

////////////////////////////////////////////////////////////////////////////////

extern const SettingsSeconds max_execution_time;

////////////////////////////////////////////////////////////////////////////////

} // namespace DB::Setting


namespace NYT::NClickHouseServer {

using namespace NApi;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NHydra;
using namespace NLogging;
using namespace NObjectClient;
using namespace NTracing;
using namespace NTransactionClient;
using namespace NYPath;
using namespace NYson;
using namespace NYTree;
using namespace NStatisticPath;

////////////////////////////////////////////////////////////////////////////////

TLogger QueryLogger("Query");

////////////////////////////////////////////////////////////////////////////////

namespace {

TFuture<std::vector<TErrorOr<TObjectLock>>> DoAcquireSnapshotLocksAsync(
    const std::vector<TYPath>& paths,
    const NNative::IClientPtr& client,
    TTransactionId readTransactionId,
    const TLogger& logger)
{
    if (paths.empty()) {
        return MakeFuture<std::vector<TErrorOr<TObjectLock>>>({});
    }

    const auto& Logger = logger;

    YT_TLOG_INFO("Acquiring snapshot locks")
        .With("Paths", paths);

    auto proxy = CreateObjectServiceWriteProxy(client);
    auto batchReq = proxy.ExecuteBatch();

    for (size_t index = 0; index < paths.size(); ++index) {
        auto req = TCypressYPathProxy::Lock(paths[index]);
        req->Tag() = index;
        req->set_mode(NYT::ToProto(ELockMode::Snapshot));
        SetTransactionId(req, readTransactionId);
        batchReq->AddRequest(req);
    }

    return batchReq->Invoke()
        .Apply(BIND([pathCount = paths.size(), Logger, readTransactionId] (const TObjectServiceProxy::TRspExecuteBatchPtr& batchRsp) {
            std::vector<TErrorOr<TObjectLock>> locks(pathCount);

            for (const auto& [tag, rspOrError] : batchRsp->GetTaggedResponses<TCypressYPathProxy::TRspLock>()) {
                auto index = std::any_cast<size_t>(tag);

                if (rspOrError.IsOK()) {
                    const auto& rsp = rspOrError.Value();
                    locks[index] = TObjectLock{
                        .NodeId = FromProto<TNodeId>(rsp->node_id()),
                        .Revision = FromProto<TRevision>(rsp->revision()),
                        .ExternalTransactionId = FromProto<TTransactionId>(rsp->external_transaction_id()),
                    };
                    YT_TLOG_INFO("Snapshot lock is acquired")
                        .With("LockId", rsp->lock_id())
                        .With("NodeId", rsp->node_id())
                        .With("Revision", rsp->revision())
                        .With("ReadTransactionId", readTransactionId);
                } else {
                    locks[index] = TError(rspOrError);
                    YT_TLOG_INFO("Failed to acquire snapshot lock")
                        .With("Index", index)
                        .With(rspOrError);
                }
            }

            return locks;
        }));
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TStorageContext::TStorageContext(int index, DB::ContextPtr context, TQueryContext* queryContext)
    : Index(index)
    , QueryContext(queryContext)
    , Logger(queryContext->Logger.WithTag("StorageIndex", Index))
{
    YT_TLOG_INFO("Storage context created");

    Settings = queryContext->GetContextSettings(context);
}

TStorageContext::~TStorageContext()
{
    YT_TLOG_INFO("Storage context destroyed");
}

////////////////////////////////////////////////////////////////////////////////

DB::ContextMutablePtr PrepareContextForQuery(
    std::shared_ptr<DB::Session> session,
    const std::string& dataBaseUser,
    TDuration timeout,
    THost* host,
    std::string traceContextRoot,
    TTransactionId parentTransactionId)
{
    session->authenticate(
        dataBaseUser,
        /*password*/ "",
        DBPoco::Net::SocketAddress());

    auto contextForQuery = session->makeQueryContext();

    auto settings = contextForQuery->getSettingsCopy();
    settings[DB::Setting::max_execution_time] = DBPoco::Timespan(timeout.Seconds(), timeout.MicroSecondsOfSecond());
    contextForQuery->setSettings(settings);

    auto queryId = TQueryId::Create();

    contextForQuery->setInitialUserName(contextForQuery->getClientInfo().current_user);
    contextForQuery->setQueryKind(DB::ClientInfo::QueryKind::INITIAL_QUERY);
    contextForQuery->setInitialQueryId(ToString(queryId));
    if (parentTransactionId) {
        contextForQuery->setQueryParameter(ParamTransactionId, ToString(parentTransactionId));
    }

    auto traceContext = NTracing::TTraceContext::NewRoot(traceContextRoot);

    SetupHostContext(host, contextForQuery, queryId, std::move(traceContext));

    return contextForQuery;
}

////////////////////////////////////////////////////////////////////////////////

TQueryContext::TQueryContext(
    THost* host,
    DB::ContextPtr context,
    TQueryId queryId,
    TTraceContextPtr traceContext,
    std::optional<TString> dataLensRequestId,
    std::optional<TString> yqlOperationId,
    const TSecondaryQueryHeaderPtr& secondaryQueryHeader,
    std::vector<std::pair<TString, TString>> httpHeaders,
    std::vector<TQueryId> additionalQueryIds)
    : Logger(QueryLogger)
    , User(context->getClientInfo().initial_user)
    , TraceContext(std::move(traceContext))
    , QueryId(queryId)
    , QueryKind(static_cast<EQueryKind>(context->getClientInfo().query_kind))
    , Host(host)
    , DataLensRequestId(std::move(dataLensRequestId))
    , YqlOperationId(std::move(yqlOperationId))
    , RemoteReadTransactionIds(RemoteClustersLimit)
    , RemoteSnapshotLocks(RemoteClustersLimit)
    , RemoteDynamicTableReadTimestamps(RemoteClustersLimit)
    , RowBuffer(New<NTableClient::TRowBuffer>())
    , AdditionalQueryIds_(std::move(additionalQueryIds))
    , HttpHeaders_(std::move(httpHeaders))
    , RemoteClusters_(RemoteClustersLimit)
    , RemoteClients_(RemoteClustersLimit)
    , InitialRemoteReadTransactions_(RemoteClustersLimit)
    , RemoteObjectAttributesSnapshots_(RemoteClustersLimit)
{
    Logger.AddTag("QueryId", QueryId);
    if (DataLensRequestId) {
        Logger.AddTag("DataLensRequestId", DataLensRequestId);
    }

    YT_TLOG_INFO("Query context created")
        .With("User", User)
        .With("QueryKind", QueryKind);
    LastPhaseTime_ = StartTime_ = TInstant::Now();

    const auto& clientInfo = context->getClientInfo();

    CurrentUser = clientInfo.current_user;
    CurrentAddress = (clientInfo.current_address != nullptr) ? clientInfo.current_address->toString() : "";

    InitialUser = clientInfo.initial_user;
    InitialAddress = (clientInfo.initial_address != nullptr) ? clientInfo.initial_address->toString() : "";
    InitialQueryId = clientInfo.initial_query_id;

    if (QueryKind == EQueryKind::InitialQuery) {
        const auto& queryParams = context->getQueryParameters();
        if (auto it = queryParams.find(ParamTransactionId); it != queryParams.end()) {
            ParentTransactionId = TTransactionId::FromString(it->second);
            YT_TLOG_INFO("Query has parent transaction")
                .With("ParentTransactionId", ParentTransactionId);
        }
    }

    if (QueryKind == EQueryKind::SecondaryQuery) {
        YT_VERIFY(secondaryQueryHeader);

        for (const auto& [cluster, transactionId] : secondaryQueryHeader->RemoteReadTransactionIds) {
            Y_UNUSED(transactionId);
            RegisterRemoteCluster(cluster);
        }
        for (const auto& [cluster, locks] : secondaryQueryHeader->RemoteSnapshotLocks) {
            Y_UNUSED(locks);
            RegisterRemoteCluster(cluster);
        }
        for (const auto& [cluster, timestamp] : secondaryQueryHeader->RemoteDynamicTableReadTimestamps) {
            Y_UNUSED(timestamp);
            RegisterRemoteCluster(cluster);
        }

        ParentQueryId = secondaryQueryHeader->ParentQueryId;
        ReadTransactionId = secondaryQueryHeader->ReadTransactionId;
        SnapshotLocks = secondaryQueryHeader->SnapshotLocks;
        RemoteReadTransactionIds = secondaryQueryHeader->RemoteReadTransactionIds;
        RemoteSnapshotLocks = secondaryQueryHeader->RemoteSnapshotLocks;
        DynamicTableReadTimestamp = secondaryQueryHeader->DynamicTableReadTimestamp;
        RemoteDynamicTableReadTimestamps = secondaryQueryHeader->RemoteDynamicTableReadTimestamps;
        WriteTransactionId = secondaryQueryHeader->WriteTransactionId;
        CreatedTablePath = secondaryQueryHeader->CreatedTablePath;

        for (const auto& cluster : RemoteClusters_) {
            if (!RemoteReadTransactionIds.contains(cluster)) {
                THROW_ERROR_EXCEPTION("Missing remote read transaction in secondary query")
                    .With("cluster", cluster);
            }
            if (!RemoteSnapshotLocks.contains(cluster)) {
                THROW_ERROR_EXCEPTION("Missing snapshot locks for remote cluster in secondary query")
                    .With("cluster", cluster);
            }
            if (!RemoteDynamicTableReadTimestamps.contains(cluster)) {
                THROW_ERROR_EXCEPTION("Missing dynamic table read timestamp for remote cluster")
                    .With("cluster", cluster);
            }
        }

        if (secondaryQueryHeader->RuntimeVariables) {
            RuntimeVariables_->MergeFrom(secondaryQueryHeader->RuntimeVariables);
        }

        QueryDepth = secondaryQueryHeader->QueryDepth;

        Logger
            .AddTag("InitialQueryId", InitialQueryId)
            .AddTag("ParentQueryId", ParentQueryId);
    }
    Interface = static_cast<EInterface>(clientInfo.interface);
    if (Interface == EInterface::HTTP) {
        HttpUserAgent = clientInfo.http_user_agent;
    }

    SessionSettings = ParseCustomSettings(
        Host->GetEffectiveConfig()->QuerySettings,
        context->getSettingsRef().changes(),
        Logger);

    if (ParentTransactionId) {
        SessionSettings->Execution->TableReadLockMode = ETableReadLockMode::Sync;
    }

    YT_TLOG_INFO("Query client info")
        .With("CurrentUser", CurrentUser)
        .With("CurrentAddress", CurrentAddress)
        .With("InitialUser", InitialUser)
        .With("InitialAddress", InitialAddress)
        .With("Interface", Interface)
        .With("HttpUserAgent", HttpUserAgent)
        .With("QueryKind", QueryKind);

    if (SessionSettings->Testing->HangControlInvoker) {
        auto longAction = BIND([] {
            std::this_thread::sleep_for(std::chrono::hours(1));
        });
        Host->GetControlInvoker()->Invoke(longAction);
    }
}

// Fake query context constructor.
TQueryContext::TQueryContext(THost* host, NNative::IClientPtr client)
    : QueryKind(EQueryKind::NoQuery)
    , Host(host)
    , RemoteReadTransactionIds(RemoteClustersLimit)
    , RemoteSnapshotLocks(RemoteClustersLimit)
    , RemoteDynamicTableReadTimestamps(RemoteClustersLimit)
    , SessionSettings(New<TQuerySettings>())
    , Client_(std::move(client))
    , RemoteClusters_(RemoteClustersLimit)
    , RemoteClients_(RemoteClustersLimit)
    , InitialRemoteReadTransactions_(RemoteClustersLimit)
    , RemoteObjectAttributesSnapshots_(RemoteClustersLimit)
{ }

TQueryContextPtr TQueryContext::CreateFake(THost* host, NNative::IClientPtr client)
{
    return New<TQueryContext>(host, std::move(client));
}

TQueryContext::~TQueryContext()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    ReleaseRemoteResources();

    // Do not need to do anything for fake query context.
    if (QueryKind == EQueryKind::NoQuery) {
        return;
    }

    MoveToPhase(EQueryPhase::Finish);

    if (TraceContext) {
        TraceContext->Finish();
    }

    if (!FinishTime_) {
        return;
    }

    auto duration = FinishTime_ - StartTime_;

    if (QueryKind == EQueryKind::InitialQuery) {
        Host->GetQueryRegistry()->AccountTotalDuration(duration);
    }

    YT_TLOG_INFO("Query time statistics")
        .With("StartTime", StartTime_)
        .With("FinishTime", FinishTime_)
        .With("Duration", duration);
    YT_TLOG_INFO("Query phase debug string")
        .With("DebugString", PhaseDebugString_);
    YT_TLOG_INFO("Query context destroyed");
}

const NNative::IClientPtr& TQueryContext::Client() const
{
    {
        auto readerGuard = ReaderGuard(ClientLock_);
        if (Client_) {
            return Client_;
        }
    }

    auto client = Host->CreateClient(User);
    {
        auto writerGuard = WriterGuard(ClientLock_);
        if (!Client_) {
            Client_ = client;
        }
    }

    return Client_;
}

NNative::IClientPtr TQueryContext::Client(const std::optional<std::string>& cluster) const
{
    if (!cluster) {
        return Client();
    }

    RegisterRemoteCluster(*cluster);

    {
        auto readerGuard = ReaderGuard(ClientLock_);
        if (auto it = RemoteClients_.find(*cluster); it != RemoteClients_.end()) {
            return it->second;
        }
    }

    auto remoteClient = Host->CreateClient(User, cluster);
    NNative::IClientPtr result;
    {
        auto writerGuard = WriterGuard(ClientLock_);
        auto it = RemoteClients_.find(*cluster);
        if (it == RemoteClients_.end()) {
            it = RemoteClients_.emplace(*cluster, remoteClient).first;
        }
        result = it->second;
    }
    return result;
}

void TQueryContext::RegisterRemoteCluster(const std::string& cluster) const
{
    bool limitExceeded = false;
    {
        auto writerGuard = WriterGuard(ClientLock_);
        if (!RemoteClusters_.contains(cluster)) {
            if (RemoteClusters_.size() >= RemoteClustersLimit) {
                limitExceeded = true;
            } else {
                RemoteClusters_.insert(cluster);
            }
        }
    }

    if (limitExceeded) {
        THROW_ERROR_EXCEPTION("Remote cluster limit exceeded")
            .With("cluster", cluster)
            .With("limit", RemoteClustersLimit);
    }
}

TTransactionId TQueryContext::GetReadTransactionId(const std::optional<std::string>& cluster) const
{
    if (!cluster) {
        return ReadTransactionId;
    }
    auto it = RemoteReadTransactionIds.find(*cluster);
    if (it == RemoteReadTransactionIds.end()) {
        THROW_ERROR_EXCEPTION("Missing remote read transaction in secondary query")
            .With("cluster", *cluster);
    }
    return it->second;
}

TTimestamp TQueryContext::GetDynamicTableReadTimestamp(const std::optional<std::string>& cluster) const
{
    if (!cluster) {
        return DynamicTableReadTimestamp;
    }

    auto it = RemoteDynamicTableReadTimestamps.find(*cluster);
    if (it == RemoteDynamicTableReadTimestamps.end()) {
        THROW_ERROR_EXCEPTION("Missing dynamic table read timestamp for remote cluster")
            .With("cluster", *cluster);
    }
    return it->second;
}

TQuerySettingsPtr TQueryContext::GetContextSettings(DB::ContextPtr context) const
{
    return ParseCustomSettings(SessionSettings, context->getSettingsRef().changes(), Logger);
}

void TQueryContext::MoveToPhase(EQueryPhase nextPhase)
{
    // Weak check. CurrentPhase_ changes in monotonic manner, so it
    // may result in false-positive, but not false-negative.
    if (nextPhase <= QueryPhase_.load()) {
        return;
    }

    auto guard = Guard(PhaseLock_);

    if (nextPhase <= QueryPhase_.load()) {
        return;
    }

    auto currentTime = TInstant::Now();
    auto duration = currentTime - LastPhaseTime_;
    PhaseDebugString_ += Format(" - %v - %v", duration, nextPhase);

    auto oldPhase = QueryPhase_.load();

    YT_TLOG_INFO("Query phase changed")
        .With("FromPhase", oldPhase)
        .With("ToPhase", nextPhase)
        .With("Duration", duration);

    if (QueryKind == EQueryKind::InitialQuery && (oldPhase == EQueryPhase::Preparation || oldPhase == EQueryPhase::Execution)) {
        Host->GetQueryRegistry()->AccountPhaseDuration(oldPhase, duration);
    }

    QueryPhase_ = nextPhase;
    LastPhaseTime_ = currentTime;

    guard.Release();

    AddStatisticsSample("phase_duration_us"_L / TStatisticPathLiteral(ToString(oldPhase)), duration.MicroSeconds());

    // It is effectively useless to count queries in state "Finish" in query registry,
    // and also we do not want exceptions to throw in query context destructor.
    if (nextPhase != EQueryPhase::Finish) {
        WaitFor(BIND(
            &TQueryRegistry::AccountPhaseCounter,
            Host->GetQueryRegistry(),
            MakeStrong(this),
            oldPhase,
            nextPhase)
            .AsyncVia(Host->GetControlInvoker())
            .Run())
            .ThrowOnError();
    }
}

EQueryPhase TQueryContext::GetQueryPhase() const
{
    return QueryPhase_.load();
}

void TQueryContext::Finish()
{
    FinishTime_ = TInstant::Now();
    Progress_.Finish();
}

void TQueryContext::ReleaseRemoteResources()
{
    // Native transactions are started with AutoAbort enabled. Dropping the
    // last reference aborts an active transaction and stops its pinger.
    InitialRemoteReadTransactions_.clear();
    RemoteObjectAttributesSnapshots_.clear();

    THashSet<std::string> remoteClusters(RemoteClustersLimit);
    THashMap<std::string, NNative::IClientPtr> remoteClients(RemoteClustersLimit);
    {
        auto writerGuard = WriterGuard(ClientLock_);
        RemoteClusters_.swap(remoteClusters);
        RemoteClients_.swap(remoteClients);
    }
    // Keep destruction of clients and cluster names outside the spinlock.
}

TInstant TQueryContext::GetStartTime() const
{
    return StartTime_;
}

TInstant TQueryContext::GetFinishTime() const
{
    return FinishTime_;
}

TStorageContext* TQueryContext::FindStorageContext(const DB::IStorage* storage)
{
    {
        auto readerGuard = ReaderGuard(StorageToStorageContextLock_);
        auto it = StorageToStorageContext_.find(storage);
        if (it != StorageToStorageContext_.end()) {
            return it->second.Get();
        }
    }
    return nullptr;
}

TStorageContext* TQueryContext::GetOrRegisterStorageContext(const DB::IStorage* storage, DB::ContextPtr context)
{
    if (auto* storageContext = FindStorageContext(storage)) {
        return storageContext;
    }

    {
        auto writerGuard = WriterGuard(StorageToStorageContextLock_);
        auto storageIndex = StorageToStorageContext_.size();
        const auto& storageContext = (StorageToStorageContext_[storage] =
            New<TStorageContext>(storageIndex, context, this));
        return storageContext.Get();
    }
}

const TClusterNodes& TQueryContext::GetClusterNodesSnapshot()
{
    if (!ClusterNodesSnapshot_) {
        ClusterNodesSnapshot_ = Host->GetNodes(/*alwaysIncludeLocal*/ true);
    }
    return *ClusterNodesSnapshot_;
}

std::vector<TErrorOr<IAttributeDictionaryPtr>> TQueryContext::GetObjectAttributesSnapshot(
    const std::vector<TYPath>& paths)
{
    std::vector<TYPath> pathsToFetch;
    pathsToFetch.reserve(paths.size());

    for (const auto& path : paths) {
        if (!ObjectAttributesSnapshot_.contains(path)) {
            pathsToFetch.push_back(path);
        }
    }

    SortUnique(pathsToFetch);

    if (CreatedTablePath && pathsToFetch.size() == 1 && pathsToFetch.front() == CreatedTablePath) {
        // Special case when ClickHouse fetches the table created in the current query.
        // This table exists only in the write transaction so far.
        auto attributes = FetchTableAttributes(pathsToFetch, WriteTransactionId);

        // NB(coteeq): We do not do a preliminary permission check, because
        // the permission here is always 'write' and RLS does not affect writes.
        AddAttributesToSnapshot(
            std::move(pathsToFetch),
            std::move(attributes),
            {TErrorOr(EPreliminaryCheckPermissionResult::RowLevelAceNotPresent)});
    } else if (QueryKind == EQueryKind::InitialQuery) {
        switch (SessionSettings->Execution->TableReadLockMode) {
            case ETableReadLockMode::Sync: {
                LockAndFetchAttributesSync(pathsToFetch);
                break;
            }
            case ETableReadLockMode::BestEffort: {
                LockAndFetchAttributesBestEffort(pathsToFetch);
                break;
            }
            case ETableReadLockMode::None: {
                auto preliminaryCheckPermissionResultsFuture = Host->PreliminaryCheckPermissions(pathsToFetch, User);
                auto attributes = Host->GetObjectAttributesCached(pathsToFetch, Client());
                auto preliminaryCheckPermissionResults = WaitForFast(preliminaryCheckPermissionResultsFuture.AsUnique())
                    .ValueOrThrow();
                AddAttributesToSnapshot(
                    std::move(pathsToFetch),
                    std::move(attributes),
                    std::move(preliminaryCheckPermissionResults));
                break;
            }
            default:
                YT_ABORT();
        }
    } else { // QueryKind == EQueryKind::SecondaryQuery || QueryKind == EQueryKind::NoQuery
        std::vector<TYPath> pathsToFetchFromCache;
        std::vector<TYPath> pathsToFetchUnderTx;
        pathsToFetchFromCache.reserve(pathsToFetch.size());
        pathsToFetchUnderTx.reserve(pathsToFetch.size());

        for (auto& path : pathsToFetch) {
            if (SnapshotLocks.contains(path)) {
                pathsToFetchUnderTx.push_back(std::move(path));
            } else {
                pathsToFetchFromCache.push_back(std::move(path));
            }
        }

        auto userToCheckPermissionsFor = [&] {
            if (User != "") {
                return User;
            }
            // NB(coteeq): If we do not have a user at hand, use CHYT user from config
            // (aka "yt-clickhouse"). This is only the case for a dictionary.
            YT_VERIFY(QueryKind == EQueryKind::NoQuery);
            auto rootUser = Client()->GetOptions().User;
            YT_VERIFY(rootUser);
            return *rootUser;
        }();

        auto attributesUnderTxFuture = FetchTableAttributesAsync(pathsToFetchUnderTx, ReadTransactionId);
        // NB(coteeq): ACL always lives in the trunk, so we do not care about transactionality for permission checks.
        // The separate checks are performed so we can match check results and attributes.
        auto preliminaryCheckPermissionResultsFromCacheFuture = Host->PreliminaryCheckPermissions(
            pathsToFetchFromCache,
            userToCheckPermissionsFor);
        auto preliminaryCheckPermissionResultsUnderTxFuture = Host->PreliminaryCheckPermissions(
            pathsToFetchUnderTx,
            userToCheckPermissionsFor);

        auto attributesFromCache = Host->GetObjectAttributesCached(pathsToFetchFromCache, Client());

        WaitFor(
            AllSucceeded(
                std::vector({
                    attributesUnderTxFuture.AsVoid(),
                    preliminaryCheckPermissionResultsFromCacheFuture.AsVoid(),
                    preliminaryCheckPermissionResultsUnderTxFuture.AsVoid(),
                })))
            .ThrowOnError();

        auto attributesUnderTx = attributesUnderTxFuture
            .AsUnique().GetOrCrash()
            .ValueOrThrow();

        auto preliminaryCheckPermissionResultsFromCache = preliminaryCheckPermissionResultsFromCacheFuture
            .AsUnique().GetOrCrash()
            .ValueOrThrow();
        auto preliminaryCheckPermissionResultsUnderTx = preliminaryCheckPermissionResultsUnderTxFuture
            .AsUnique().GetOrCrash()
            .ValueOrThrow();

        AddAttributesToSnapshot(
            std::move(pathsToFetchFromCache),
            std::move(attributesFromCache),
            std::move(preliminaryCheckPermissionResultsFromCache));
        AddAttributesToSnapshot(
            std::move(pathsToFetchUnderTx),
            std::move(attributesUnderTx),
            std::move(preliminaryCheckPermissionResultsUnderTx));
    }

    std::vector<TErrorOr<IAttributeDictionaryPtr>> result;
    result.reserve(paths.size());

    for (const auto& path : paths) {
        result.push_back(GetOrCrash(ObjectAttributesSnapshot_, path));

        const auto& attributesOrError = result.back();
        if (attributesOrError.IsOK()) {
            const auto& attributes = attributesOrError.Value();

            if (Host->GetConfig()->CheckChytBanned) {
                if (attributes->Get<bool>("chyt_banned", false)) {
                    THROW_ERROR_EXCEPTION("Table %Qv is banned via \"chyt_banned\" attribute", path);
                }
            }
        }
    }

    return result;
}

std::vector<TErrorOr<IAttributeDictionaryPtr>> TQueryContext::GetObjectAttributesSnapshot(
    const std::vector<TYPath>& paths,
    const std::string& cluster)
{
    RegisterRemoteCluster(cluster);
    auto& snapshot = RemoteObjectAttributesSnapshots_[cluster];
    std::vector<TYPath> pathsToFetch;
    for (const auto& path : paths) {
        if (!snapshot.contains(path)) {
            pathsToFetch.push_back(path);
        }
    }
    SortUnique(pathsToFetch);

    if (!pathsToFetch.empty()) {
        auto client = Client(cluster);
        auto& locks = RemoteSnapshotLocks[cluster];

        if (QueryKind == EQueryKind::InitialQuery) {
            std::vector<TYPath> pathsToLock;
            for (const auto& path : pathsToFetch) {
                if (!locks.contains(path)) {
                    pathsToLock.push_back(path);
                }
            }
            auto lockResults = TryAcquireSnapshotLocks(pathsToLock, cluster);
            YT_VERIFY(lockResults.size() == pathsToLock.size());
            for (const auto& [index, path] : SEnumerate(pathsToLock)) {
                if (!lockResults[index].IsOK()) {
                    snapshot.emplace(path, TError(lockResults[index]));
                }
            }
        }

        auto transactionIt = RemoteReadTransactionIds.find(cluster);
        if (transactionIt == RemoteReadTransactionIds.end()) {
            THROW_ERROR_EXCEPTION("Missing remote read transaction in secondary query")
                .With("cluster", cluster);
        }

        std::vector<TYPath> fetchablePaths;
        std::vector<TYPath> resolvedPaths;
        for (const auto& path : pathsToFetch) {
            if (snapshot.contains(path)) {
                continue;
            }
            auto lockIt = locks.find(path);
            if (lockIt == locks.end() || !lockIt->second.NodeId) {
                snapshot.emplace(path, TError("Missing snapshot lock for remote table %v", path));
                continue;
            }
            fetchablePaths.push_back(path);
            resolvedPaths.push_back(Format("#%v", lockIt->second.NodeId));
        }

        std::vector<NSecurityClient::TPermissionKey> permissionKeys;
        permissionKeys.reserve(fetchablePaths.size());
        for (const auto& path : resolvedPaths) {
            permissionKeys.push_back(NSecurityClient::TPermissionKey{
                .Path = path,
                .User = User,
                .Permission = EPermission::Read,
                .Columns = std::nullopt,
                .CallerIsRlsAware = true,
            });
        }

        auto permissionResultsFuture = client->GetNativeConnection()->GetPermissionCache()->GetMany(permissionKeys);
        TTransactionalOptions transactionalOptions;
        transactionalOptions.TransactionId = transactionIt->second;
        auto attributesFuture = Host->GetObjectAttributesDirect(
            resolvedPaths,
            /*revisions*/ {},
            client,
            *SessionSettings->CypressReadOptions,
            transactionalOptions);

        WaitFor(AllSucceeded(std::vector({permissionResultsFuture.AsVoid(), attributesFuture.AsVoid()})))
            .ThrowOnError();
        auto permissionResults = WaitFor(permissionResultsFuture).ValueOrThrow();
        auto attributes = WaitFor(attributesFuture).ValueOrThrow();
        YT_VERIFY(permissionResults.size() == fetchablePaths.size());
        YT_VERIFY(attributes.size() == fetchablePaths.size());
        for (const auto& [index, path] : SEnumerate(fetchablePaths)) {
            if (!permissionResults[index].IsOK()) {
                snapshot.emplace(path, TError(permissionResults[index]));
            } else {
                if (attributes[index].IsOK() && permissionResults[index].Value().RowLevelAcl) {
                    // Disable trivial count() so the normal read path enforces RLS.
                    attributes[index].Value()->Remove("row_count");
                }
                snapshot.emplace(path, std::move(attributes[index]));
            }
        }
    }

    std::vector<TErrorOr<IAttributeDictionaryPtr>> result;
    result.reserve(paths.size());
    for (const auto& path : paths) {
        result.push_back(GetOrCrash(snapshot, path));
        if (result.back().IsOK() && Host->GetConfig()->CheckChytBanned &&
            result.back().Value()->Get<bool>("chyt_banned", false))
        {
            THROW_ERROR_EXCEPTION("Table %Qv is banned via \"chyt_banned\" attribute", path)
                .With("cluster", cluster);
        }
    }
    return result;
}

void TQueryContext::DeleteObjectAttributesFromSnapshot(
    const std::vector<TYPath>& paths)
{
    for (const auto& path : paths) {
        ObjectAttributesSnapshot_.erase(path);
    }
}

void TQueryContext::InitializeQueryWriteTransaction()
{
    if (InitialQueryWriteTransaction_) {
        return;
    }
    if (QueryKind != EQueryKind::InitialQuery || WriteTransactionId) {
        THROW_ERROR_EXCEPTION(
            "Unexpected transaction initialization; "
            "this is a bug; please, file an issue in CHYT queue")
            .With("transaction_id", WriteTransactionId)
            .With("query_kind", QueryKind);
    }
    InitialQueryWriteTransaction_ = WaitFor(Client()->StartNativeTransaction(
        ETransactionType::Master,
        {.ParentId = ParentTransactionId}))
        .ValueOrThrow();
    WriteTransactionId = InitialQueryWriteTransaction_->GetId();

    YT_TLOG_INFO("Write transaction started")
        .With("WriteTransactionId", WriteTransactionId)
        .With("ParentTransactionId", ParentTransactionId);
}

ITransactionPtr TQueryContext::GetOrStartDynamicTableWriteTransaction()
{
    YT_VERIFY(QueryKind == EQueryKind::InitialQuery);

    if (!DynamicTableWriteTransaction_) {
        DynamicTableWriteTransaction_ = WaitFor(Client()->StartTransaction(ETransactionType::Tablet))
            .ValueOrThrow();

        YT_TLOG_INFO("Dynamic table write transaction started")
            .With("WriteTransactionId", DynamicTableWriteTransaction_->GetId());
    }

    return DynamicTableWriteTransaction_;
}

void TQueryContext::CommitWriteTransaction()
{
    if (DynamicTableWriteTransaction_) {
        auto timerGuard = CreateStatisticsTimerGuard("/sink_to_storage/commit_time"_SP);
        WaitFor(DynamicTableWriteTransaction_->Commit())
            .ThrowOnError();
    }
    if (InitialQueryWriteTransaction_) {
        WaitFor(InitialQueryWriteTransaction_->Commit())
            .ThrowOnError();
    }
}

void TQueryContext::InitializeQueryReadTransactionFuture()
{
    if (ReadTransactionFuture_) {
        return;
    }

    YT_VERIFY(QueryKind == EQueryKind::InitialQuery);

    auto transactionFuture = Client()->StartNativeTransaction(
        ETransactionType::Master,
        {.ParentId = ParentTransactionId});
    auto timestampFuture = Client()->GetTimestampProvider()->GenerateTimestamps();

    ReadTransactionFuture_ = AllSucceeded(std::vector{transactionFuture.AsVoid(), timestampFuture.AsVoid()})
        .Apply(BIND([transactionFuture, timestampFuture] {
            return TTransactionWithTimestamp{transactionFuture.GetOrCrash().Value(), timestampFuture.GetOrCrash().Value()};
        }));

    YT_TLOG_INFO("Query read transaction future initialized");
}

void TQueryContext::SaveQueryReadTransaction()
{
    if (!ReadTransactionFuture_) {
        return;
    }

    if (InitialQueryReadTransaction_ || ReadTransactionId || DynamicTableReadTimestamp != AsyncLastCommittedTimestamp) {
        // Already saved.
        YT_VERIFY(InitialQueryReadTransaction_ && ReadTransactionId && DynamicTableReadTimestamp != AsyncLastCommittedTimestamp);
        return;
    }

    auto tx = WaitFor(ReadTransactionFuture_)
        .ValueOrThrow();

    InitialQueryReadTransaction_ = tx.Transaction;
    DynamicTableReadTimestamp = tx.Timestamp;
    ReadTransactionId = InitialQueryReadTransaction_->GetId();

    YT_TLOG_INFO("Read transaction saved")
        .With("ReadTransactionId", ReadTransactionId)
        .With("DynamicTableReadTimestamp", DynamicTableReadTimestamp);
}

TFuture<std::vector<TErrorOr<TObjectLock>>> TQueryContext::DoAcquireSnapshotLocks(const std::vector<TYPath>& paths)
{
    std::vector<TErrorOr<TObjectLock>> result(paths.size());
    std::vector<bool> notSet(paths.size());

    std::vector<TYPath> pathsToLock;
    pathsToLock.reserve(paths.size());

    for (size_t index = 0; index < paths.size(); ++index) {
        if (auto it = SnapshotLocks.find(paths[index]); it != SnapshotLocks.end()) {
            result[index] = it->second;
        } else {
            pathsToLock.push_back(paths[index]);
            notSet[index] = true;
        }
    }

    if (pathsToLock.empty()) {
        return MakeFuture(std::move(result));
    }

    InitializeQueryReadTransactionFuture();

    return ReadTransactionFuture_
        .Apply(BIND([pathsToLock = std::move(pathsToLock), client = Client(), logger = Logger]
            (const TTransactionWithTimestamp& tx)
        {
            return DoAcquireSnapshotLocksAsync(pathsToLock, client, tx.Transaction->GetId(), logger);
        }))
        .AsUnique().Apply(BIND([notSet = std::move(notSet), result = std::move(result)]
            (std::vector<TErrorOr<TObjectLock>>&& newLocks) mutable
        {
            size_t curLock = 0;
            for (size_t index = 0; index < result.size(); ++index) {
                if (notSet[index]) {
                    result[index] = std::move(newLocks[curLock]);
                    ++curLock;
                }
            }
            YT_VERIFY(curLock == newLocks.size());
            return result;
        }));
}

void TQueryContext::LockAndFetchAttributesSync(std::vector<TYPath> pathsToFetch)
{
    // To speed up fetching, we fetch attributes and acquire snapshot locks in parallel.
    // It may lead to inconsistency if we fetch attributes before locking the node,
    // but we can detect it via revision attribute and refetch such paths.
    auto locksFuture = DoAcquireSnapshotLocks(pathsToFetch);
    auto attributesFuture = FetchTableAttributesAsync(pathsToFetch, NullTransactionId);
    auto preliminaryCheckPermissionResultsFuture = Host->PreliminaryCheckPermissions(pathsToFetch, User);

    WaitForFast(
        AllSucceeded(
            std::vector{
                locksFuture.AsVoid(),
                attributesFuture.AsVoid(),
                preliminaryCheckPermissionResultsFuture.AsVoid(),
            }))
        .ThrowOnError();

    SaveQueryReadTransaction();

    auto locks = locksFuture.GetOrCrash().Value();
    auto attributes = attributesFuture.GetOrCrash().Value();
    auto preliminaryCheckPermissionResults = preliminaryCheckPermissionResultsFuture.GetOrCrash().Value();

    std::vector<TYPath> pathsToRefetch;
    std::vector<TErrorOr<EPreliminaryCheckPermissionResult>> preliminaryResultsForRefetchedPaths;

    auto addToRefetch = [&] (int index) {
        YT_VERIFY(preliminaryCheckPermissionResults[index].IsOK());
        pathsToRefetch.push_back(std::move(pathsToFetch[index]));
        preliminaryResultsForRefetchedPaths.push_back(std::move(preliminaryCheckPermissionResults[index]));
    };

    for (size_t index = 0; index < pathsToFetch.size(); ++index) {
        if (!preliminaryCheckPermissionResults[index].IsOK()) {
            AddAttributesToSnapshot(
                std::move(pathsToFetch[index]),
                std::move(attributes[index]),
                std::move(preliminaryCheckPermissionResults[index]));
        } else if (!locks[index].IsOK()) {
            AddAttributesToSnapshot(
                std::move(pathsToFetch[index]),
                std::move(TError(locks[index])),
                std::move(preliminaryCheckPermissionResults[index]));
        } else {
            auto lock = locks[index].Value();
            SnapshotLocks.emplace(pathsToFetch[index], lock);

            if (!attributes[index].IsOK()) {
                // Successfully locked, but got an error during fetching attributes.
                // Probably the table has been deleted. Need to refetch under the transaction.
                addToRefetch(index);
            } else {
                auto id = attributes[index].Value()->Get<TObjectId>("id", NullObjectId);
                auto revision = attributes[index].Value()->Get<TRevision>("revision", NullRevision);

                if (id == lock.NodeId && revision == lock.Revision) {
                    AddAttributesToSnapshot(
                        std::move(pathsToFetch[index]),
                        std::move(attributes[index]),
                        std::move(preliminaryCheckPermissionResults[index]));
                } else {
                    // Object has changed. Need to refetch under the transaction.
                    addToRefetch(index);
                }
            }
        }
    }

    YT_VERIFY(pathsToRefetch.size() == preliminaryResultsForRefetchedPaths.size());

    // Finally, if we detected node changes, we need to refetch them again under the transaction.
    if (!pathsToRefetch.empty()) {
        auto attributes = FetchTableAttributes(pathsToRefetch, ReadTransactionId);
        AddAttributesToSnapshot(
            std::move(pathsToRefetch),
            std::move(attributes),
            std::move(preliminaryResultsForRefetchedPaths));
    }
}

void TQueryContext::LockAndFetchAttributesBestEffort(std::vector<TYPath> pathsToFetch)
{
    auto preliminaryCheckPermissionResultsFuture = Host->PreliminaryCheckPermissions(pathsToFetch, User);
    auto attributes = Host->GetObjectAttributesCached(pathsToFetch, Client());
    std::vector<TYPath> pathsToLock;

    for (size_t index = 0; index < pathsToFetch.size(); ++index) {
        if (attributes[index].IsOK() && attributes[index].Value()->Get<bool>("dynamic", false)) {
            pathsToLock.push_back(pathsToFetch[index]);
        }
    }

    // In best_effort mode we acquire locks for dynamic tables asynchronously and do not wait for them.
    YT_UNUSED_FUTURE(DoAcquireSnapshotLocks(pathsToLock));
    // But we do need to remember locks not to lock paths twice and to know whether to read
    // a table under the transaction or not on worker instances.
    // The exact lock value (node id/revision) matters only for Sync mode.
    for (const auto& path : pathsToLock) {
        SnapshotLocks.emplace(path, TObjectLock{});
    }

    auto preliminaryCheckPermissionResults = WaitForFast(preliminaryCheckPermissionResultsFuture.AsUnique())
            .ValueOrThrow();
    AddAttributesToSnapshot(
        std::move(pathsToFetch),
        std::move(attributes),
        std::move(preliminaryCheckPermissionResults));
}

void TQueryContext::AddAttributesToSnapshot(
    TYPath path,
    TErrorOr<IAttributeDictionaryPtr> attributes,
    TErrorOr<EPreliminaryCheckPermissionResult> preliminaryCheckPermissionResult)
{
    if (!preliminaryCheckPermissionResult.IsOK()) {
        ObjectAttributesSnapshot_.emplace(std::move(path), TError(std::move(preliminaryCheckPermissionResult)));
    } else {
        switch (preliminaryCheckPermissionResult.Value()) {
            case EPreliminaryCheckPermissionResult::RowLevelAceNotPresent: {
                ObjectAttributesSnapshot_.emplace(std::move(path), std::move(attributes));
                break;
            }
            case EPreliminaryCheckPermissionResult::ResolveError:
                // NB(coteeq): If preliminary check ended up with a resolve error,
                // the trunk node must have been deleted and we have no chance to
                // actually check RLS permissions (and get predicates for a user).
                // So we just log the error and move on, hoping that this attack
                // vector is unpopular enough.
                // TODO(coteeq): We can actually save effective ACL in the lock
                // object on master and use it to check permissions.
                YT_TLOG_WARNING("Table was removed in trunk between locking and checking permissions")
                    .With("Path", path);
                [[fallthrough]];
            case EPreliminaryCheckPermissionResult::RowLevelAcePresent: {
                if (attributes.IsOK()) {
                    // Force reset row count, to disable "trivial count()" optimization.
                    // This will make CH do a full scan for a simple "SELECT count() FROM ...",
                    // but that is exactly what we want in case of RLS.
                    attributes.Value()->Remove("row_count");
                }
                ObjectAttributesSnapshot_.emplace(std::move(path), std::move(attributes));
            }
        }
    }
}

void TQueryContext::AddAttributesToSnapshot(
    std::vector<TYPath>&& paths,
    std::vector<TErrorOr<IAttributeDictionaryPtr>>&& attributes,
    std::vector<TErrorOr<EPreliminaryCheckPermissionResult>>&& preliminaryCheckPermissionResults)
{
    YT_VERIFY(paths.size() == attributes.size());
    YT_VERIFY(paths.size() == preliminaryCheckPermissionResults.size());
    for (size_t index = 0; index < paths.size(); ++index) {
        AddAttributesToSnapshot(
            std::move(paths[index]),
            std::move(attributes[index]),
            std::move(preliminaryCheckPermissionResults[index]));
    }
}

TYPath TQueryContext::GetNodeIdOrPath(const TYPath& path) const
{
    // NB: Reading by node id makes sense only for Sync mode.
    if (SessionSettings->Execution->TableReadLockMode != ETableReadLockMode::Sync) {
        return path;
    }

    auto lockIt = SnapshotLocks.find(path);
    return (lockIt != SnapshotLocks.end()) ? Format("#%v", lockIt->second.NodeId) : path;
}

TYPath TQueryContext::GetNodeIdOrPath(const TYPath& path, const std::string& cluster) const
{
    auto clusterIt = RemoteSnapshotLocks.find(cluster);
    if (clusterIt == RemoteSnapshotLocks.end()) {
        return path;
    }

    auto lockIt = clusterIt->second.find(path);
    return (lockIt != clusterIt->second.end()) ? Format("#%v", lockIt->second.NodeId) : path;
}

void TQueryContext::AcquireSnapshotLocks(const std::vector<TYPath>& paths)
{
    for (const auto& error : TryAcquireSnapshotLocks(paths)) {
        error.ThrowOnError();
    }
}

std::vector<TError> TQueryContext::TryAcquireSnapshotLocks(const std::vector<TYPath>& paths)
{
    if (paths.empty()) {
        return {};
    }

    auto locks = WaitForFast(DoAcquireSnapshotLocks(paths).AsUnique())
        .ValueOrThrow();

    SaveQueryReadTransaction();

    std::vector<TError> result(paths.size());
    for (size_t index = 0; index < paths.size(); ++index) {
        if (locks[index].IsOK()) {
            SnapshotLocks.emplace(paths[index], locks[index].Value());
        }
        result[index] = std::move(locks[index]);
    }
    return result;
}

void TQueryContext::EnsureRemoteReadTransaction(const std::string& cluster)
{
    if (QueryKind == EQueryKind::NoQuery) {
        THROW_ERROR_EXCEPTION("Cross-cluster reads are not supported outside a SELECT query")
            .With("cluster", cluster);
    }
    if (ParentTransactionId) {
        THROW_ERROR_EXCEPTION("Cross-cluster reads cannot use a parent transaction")
            .With("cluster", cluster)
            .With("parent_transaction_id", ParentTransactionId);
    }

    if (QueryKind != EQueryKind::InitialQuery) {
        if (!RemoteReadTransactionIds.contains(cluster)) {
            THROW_ERROR_EXCEPTION("Missing remote read transaction in secondary query")
                .With("cluster", cluster);
        }
        return;
    }

    if (InitialRemoteReadTransactions_.contains(cluster)) {
        return;
    }

    auto client = Client(cluster);
    TTransactionStartOptions transactionOptions;
    transactionOptions.AutoAbort = true;
    auto transactionFuture = client->StartNativeTransaction(ETransactionType::Master, transactionOptions);
    auto timestampFuture = client->GetTimestampProvider()->GenerateTimestamps();
    WaitFor(AllSucceeded(std::vector{transactionFuture.AsVoid(), timestampFuture.AsVoid()}))
        .ThrowOnError();

    auto transaction = WaitFor(transactionFuture).ValueOrThrow();
    auto timestamp = WaitFor(timestampFuture).ValueOrThrow();
    RemoteReadTransactionIds[cluster] = transaction->GetId();
    RemoteDynamicTableReadTimestamps[cluster] = timestamp;
    auto transactionId = transaction->GetId();
    InitialRemoteReadTransactions_.emplace(cluster, std::move(transaction));
    YT_TLOG_INFO("Remote query read transaction initialized")
        .With("Cluster", cluster)
        .With("ReadTransactionId", transactionId)
        .With("DynamicTableReadTimestamp", timestamp);
}

void TQueryContext::AcquireSnapshotLocks(
    const std::vector<TYPath>& paths,
    const std::string& cluster)
{
    for (const auto& error : TryAcquireSnapshotLocks(paths, cluster)) {
        error.ThrowOnError();
    }
}

std::vector<TError> TQueryContext::TryAcquireSnapshotLocks(
    const std::vector<TYPath>& paths,
    const std::string& cluster)
{
    if (paths.empty()) {
        return {};
    }

    EnsureRemoteReadTransaction(cluster);

    auto& locks = RemoteSnapshotLocks[cluster];
    std::vector<TError> result(paths.size());
    std::vector<TYPath> pathsToLock;
    std::vector<size_t> indicesToLock;
    for (const auto& [index, path] : SEnumerate(paths)) {
        if (locks.contains(path)) {
            continue;
        }
        pathsToLock.push_back(path);
        indicesToLock.push_back(index);
    }

    if (QueryKind == EQueryKind::InitialQuery) {
        auto lockResults = WaitFor(DoAcquireSnapshotLocksAsync(
            pathsToLock,
            Client(cluster),
            GetOrCrash(RemoteReadTransactionIds, cluster),
            Logger))
            .ValueOrThrow();
        YT_VERIFY(lockResults.size() == pathsToLock.size());
        YT_VERIFY(indicesToLock.size() == pathsToLock.size());
        for (const auto& [lockIndex, path] : SEnumerate(pathsToLock)) {
            auto resultIndex = indicesToLock[lockIndex];
            if (lockResults[lockIndex].IsOK()) {
                locks.emplace(path, lockResults[lockIndex].Value());
            } else {
                result[resultIndex] = TError(lockResults[lockIndex]);
            }
        }
    } else {
        for (auto resultIndex : indicesToLock) {
            result[resultIndex] = TError("Missing snapshot lock for remote path %v", paths[resultIndex])
                .With("cluster", cluster);
        }
    }

    return result;
}

void TQueryContext::AddStatisticsSample(const TStatisticPath& path, i64 sample)
{
    auto guard = Guard(QueryLogLock_);
    Statistics_.AddSample(path, sample);
}

void TQueryContext::MergeStatistics(const TStatistics& statistics)
{
    auto guard = Guard(QueryLogLock_);
    Statistics_.Merge(statistics);
}

void TQueryContext::MergeRuntimeVariables(const NYTree::IAttributeDictionaryPtr& variables)
{
    YT_VERIFY(variables);
    RuntimeVariables_->MergeFrom(*variables);
}

NYTree::IMapNodePtr TQueryContext::ForkRuntimeVarialbes() const
{
    return RuntimeVariables_->ToMap();
}

void TQueryContext::AddSecondaryQueryId(TQueryId id, DB::UInt64 totalRows, DB::UInt64 totalBytes)
{
    auto guard = Guard(QueryLogLock_);
    SecondaryQueryIds_.push_back(id);
    OnProgress({0, 0, totalRows, totalBytes});
    // Create map node here for thread-safety.
    OnSecondaryProgress(id, DB::ReadProgress(0, 0, totalRows, totalBytes));
}

std::vector<TQueryId> TQueryContext::GetAdditionalQueryIds() {
    return AdditionalQueryIds_;
}

TQueryContext::TStatisticsTimerGuard TQueryContext::CreateStatisticsTimerGuard(TStatisticPath path)
{
    return TStatisticsTimerGuard(std::move(path), MakeWeak(this));
}

TQueryFinishInfo TQueryContext::GetQueryFinishInfo()
{
    TQueryFinishInfo result;
    {
        auto guard = Guard(QueryLogLock_);
        result.Statistics = Statistics_;
        // It is unlikely that the variables will change after query is finished, but let's be safe.
        result.RuntimeVariables = RuntimeVariables_->Clone();
        result.SecondaryQueryIds = SecondaryQueryIds_;
        result.AdditionalQueryIds = AdditionalQueryIds_;
        result.HttpHeaders = HttpHeaders_;
    }

    // Add last (current) phase duration.
    TDuration lastPhaseDuration;
    {
        auto guard = Guard(PhaseLock_);
        lastPhaseDuration = TInstant::Now() - LastPhaseTime_;
    }
    result.Statistics.AddSample(
        "phase_duration_us"_L / TStatisticPathLiteral(ToString(QueryPhase_.load())),
        lastPhaseDuration.MicroSeconds());

    result.Progress = Progress_.GetValues();

    return result;
}

TFuture<std::vector<TErrorOr<IAttributeDictionaryPtr>>> TQueryContext::FetchTableAttributesAsync(
    const std::vector<TYPath>& paths,
    TTransactionId transactionId)
{
    if (paths.empty()) {
        return MakeFuture(std::vector<TErrorOr<IAttributeDictionaryPtr>>{});
    }

    std::vector<TYPath> resolvedPaths(paths.size());
    std::ranges::transform(paths, resolvedPaths.begin(), [&] (const TYPath& path) {
        return GetNodeIdOrPath(path);
    });

    TTransactionalOptions transactionalOptions{};
    transactionalOptions.TransactionId = transactionId;

    return Host->GetObjectAttributesDirect(
        resolvedPaths,
        /*revisions*/ {},
        Client(),
        *SessionSettings->CypressReadOptions,
        transactionalOptions);
}

std::vector<TErrorOr<IAttributeDictionaryPtr>> TQueryContext::FetchTableAttributes(
    const std::vector<TYPath>& paths,
    TTransactionId transactionId)
{
    return WaitForFast(FetchTableAttributesAsync(paths, transactionId).AsUnique())
        .ValueOrThrow();
}

void TQueryContext::OnProgress(const DB::Progress& progress)
{
    Progress_.Add(progress);
}

void TQueryContext::OnSecondaryProgress(TQueryId queryId, const DB::ReadProgress& progress)
{
    Progress_.AddSecondaryProgress(queryId, progress);
}

void TQueryContext::OnSecondaryFinish(TQueryId queryId)
{
    Progress_.FinishSecondaryQuery(queryId);
}

TQueryProgressValues TQueryContext::GetQueryProgress() const
{
    return Progress_.GetValues();
}

void TQueryContext::SetReadTaskCallback(DB::ReadTaskCallback readTaskCallback)
{
    YT_VERIFY(QueryKind == EQueryKind::SecondaryQuery);
    if (ReadTaskPuller_) {
        return;
    }
    ReadTaskPuller_ = New<TSecondaryQueryReadTaskPuller>(this, std::move(readTaskCallback));
}

void TQueryContext::RegisterOperandReadTasks(int operandIndex, std::vector<TSecondaryQueryReadDescriptors>&& tasks)
{
    YT_VERIFY(ReadTaskPuller_);
    ReadTaskPuller_->RegisterOperand(operandIndex, std::move(tasks));
}

TCallback<TFuture<TSecondaryQueryReadDescriptors>()> TQueryContext::GetOperandReadTaskCallback(int operandIndex) const
{
    if (!ReadTaskPuller_) {
        return {};
    }
    return BIND(&TSecondaryQueryReadTaskPuller::PullTask, ReadTaskPuller_, operandIndex);
}

////////////////////////////////////////////////////////////////////////////////

TQueryContext::TStatisticsTimerGuard::TStatisticsTimerGuard(TStatisticPath path, TWeakPtr<TQueryContext> queryContext)
    : Path_(std::move(path))
    , QueryContext_(std::move(queryContext))
{ }

TQueryContext::TStatisticsTimerGuard::~TStatisticsTimerGuard()
{
    Timer_.Stop();
    if (auto queryContext = QueryContext_.Lock()) {
        auto newPath = ParseStatisticPath(Path_.Path() + "_us").ValueOrThrow();
        queryContext->AddStatisticsSample(newPath, Timer_.GetElapsedTime().MicroSeconds());
    }
}

////////////////////////////////////////////////////////////////////////////////

void Serialize(const TQueryContext& queryContext, IYsonConsumer* consumer, const DB::QueryStatusInfo* queryStatusInfo)
{
    BuildYsonFluently(consumer)
        .BeginMap()
            .Item("user").Value(queryContext.User)
            .Item("query_kind").Value(queryContext.QueryKind)
            .Item("query_id").Value(queryContext.QueryId)
            .Item("query_phase").Value(queryContext.GetQueryPhase())
            .Item("interface").Value(ToString(queryContext.Interface))
            .DoIf(queryContext.Interface == EInterface::HTTP, [&] (TFluentMap fluent) {
                fluent
                    .Item("http_user_agent").Value(queryContext.HttpUserAgent);
            })
            .Item("current_address").Value(queryContext.CurrentAddress)
            .DoIf(queryContext.QueryKind == EQueryKind::SecondaryQuery, [&] (TFluentMap fluent) {
                fluent
                    .Item("initial_query_id").Value(queryContext.InitialQueryId)
                    .Item("parent_query_id").Value(queryContext.ParentQueryId)
                    .Item("initial_address").Value(queryContext.InitialAddress)
                    .Item("initial_user").Value(queryContext.InitialUser)
                    .Item("initial_query").Value(queryContext.InitialQuery);
            })
            .Item("query_status").Value(queryStatusInfo)
            .OptionalItem("datalens_request_id", queryContext.DataLensRequestId)
        .EndMap();
}

////////////////////////////////////////////////////////////////////////////////

struct THostContext
    : public DB::IHostContext
{
    THost* const Host;
    TQueryContextPtr QueryContext;

    explicit THostContext(THost* host)
        : Host(host)
    { }

    // Destruction of query context should be done in control invoker as
    // it non-trivially modifies query registry which may be accessed only
    // from control invoker.
    virtual ~THostContext() override
    {
        if (!QueryContext) {
            return;
        }

        QueryContext->Finish();
        Host->GetControlInvoker()->Invoke(
            BIND([host = Host, queryContext = std::move(QueryContext)] () mutable {
                host->GetQueryRegistry()->Unregister(queryContext);
                queryContext.Reset();
            }));
    }
};

void SetupHostContext(THost* host,
    DB::ContextMutablePtr context,
    TQueryId queryId,
    TTraceContextPtr traceContext,
    std::optional<TString> dataLensRequestId,
    std::optional<TString> yqlOperationId,
    const TSecondaryQueryHeaderPtr& secondaryQueryHeader,
    std::vector<std::pair<TString, TString>> httpHeaders,
    std::vector<TQueryId> additionalQueryIds)
{
    YT_VERIFY(traceContext);

    auto queryContext = New<TQueryContext>(
        host,
        context,
        queryId,
        std::move(traceContext),
        std::move(dataLensRequestId),
        std::move(yqlOperationId),
        secondaryQueryHeader,
        std::move(httpHeaders),
        std::move(additionalQueryIds));

    auto registeredHostContext = WaitFor(BIND([host, queryContext] () -> std::shared_ptr<THostContext> {
        auto hostContext = std::make_shared<THostContext>(host);
        if (!host->GetQueryRegistry()->TryRegister(queryContext)) {
            return nullptr;
        }
        hostContext->QueryContext = queryContext;
        return hostContext;
    })
        .AsyncVia(host->GetControlInvoker())
        .Run())
        .ValueOrThrow();

    if (!registeredHostContext) {
        throw DB::Exception(
            DB::ErrorCodes::QUERY_WITH_SAME_ID_IS_ALREADY_RUNNING,
            "Query with ID {} is already running",
            ToString(queryId));
    }

    context->getHostContext() = std::move(registeredHostContext);

    auto prevCallback = context->getProgressCallback();
    auto curCallback = BIND(&TQueryContext::OnProgress, queryContext);
    context->setProgressCallback([prevCallback = std::move(prevCallback), curCallback = std::move(curCallback)](const DB::Progress& progress) {
        curCallback(progress);
        if (prevCallback) {
            prevCallback(progress);
        }
    });
}

TQueryContext* GetQueryContext(DB::ContextPtr context)
{
    auto* hostContext = context->getHostContext().get();
    YT_ASSERT(dynamic_cast<THostContext*>(hostContext) != nullptr);
    auto* queryContext = static_cast<THostContext*>(hostContext)->QueryContext.Get();

    return queryContext;
}

void InvalidateCache(
    TQueryContext* queryContext,
    std::vector<std::pair<TYPath, NHydra::TRevision>> paths,
    std::optional<EInvalidateCacheMode> invalidateMode)
{
    if (!invalidateMode) {
        invalidateMode = queryContext->SessionSettings->Caching->TableAttributesInvalidateMode;
    }
    auto timeout = queryContext->SessionSettings->Caching->InvalidateRequestTimeout;
    queryContext->Host->InvalidateCachedObjectAttributesGlobally(paths, *invalidateMode, timeout);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NClickHouseServer
