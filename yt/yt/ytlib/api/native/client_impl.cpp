#include "client_impl.h"

#include "chaos_lease_type_handler.h"
#include "chaos_replicated_table_type_handler.h"
#include "chaos_table_replica_type_handler.h"
#include "config.h"
#include "connection.h"
#include "default_type_handler.h"
#include "pipeline_type_handler.h"
#include "private.h"
#include "queue_consumer_type_handler.h"
#include "queue_producer_type_handler.h"
#include "replicated_table_replica_type_handler.h"
#include "replication_card_collocation_type_handler.h"
#include "replication_card_type_handler.h"
#include "rpc_helpers.h"
#include "secondary_index_type_handler.h"
#include "table_collocation_type_handler.h"
#include "tablet_action_type_handler.h"

#include <yt/yt/ytlib/cell_master_client/cell_directory.h>

#include <yt/yt/ytlib/chaos_client/master_cache_channel.h>

#include <yt/yt/ytlib/chunk_client/chunk_service_proxy.h>

#include <yt/yt/ytlib/api/native/tablet_helpers.h>

#include <yt/yt/ytlib/chunk_client/proto/medium_directory.pb.h>

#include <yt/yt/ytlib/cypress_client/rpc_helpers.h>

#include <yt/yt/ytlib/hive/cell_directory.h>
#include <yt/yt/ytlib/hive/cell_directory_synchronizer.h>

#include <yt/yt/ytlib/misc/memory_usage_tracker.h>

#include <yt/yt/ytlib/node_tracker_client/channel.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/ytlib/transaction_client/helpers.h>
#include <yt/yt/ytlib/transaction_client/transaction_manager.h>

#include <yt/yt/ytlib/hydra/peer_channel.h>

#include <yt/yt/ytlib/query_client/functions_cache.h>

#include <yt/yt/client/tablet_client/public.h>

#include <yt/yt/client/security_client/access_control.h>
#include <yt/yt/client/security_client/helpers.h>
#include <yt/yt/client/security_client/public.h>

#include <yt/yt/client/signature/generator.h>

#include <yt/yt/core/rpc/helpers.h>
#include <yt/yt/core/rpc/retrying_channel.h>

#include <yt/yt/core/ytree/convert.h>

namespace NYT::NApi::NNative {

using namespace NChunkClient;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NHiveClient;
using namespace NHydra;
using namespace NObjectClient;
using namespace NProfiling;
using namespace NQueryClient;
using namespace NRpc;
using namespace NScheduler;
using namespace NSecurityClient;
using namespace NTableClient;
using namespace NTabletClient;
using namespace NTransactionClient;
using namespace NYPath;
using namespace NYTree;
using namespace NYson;

using NNodeTrackerClient::CreateNodeChannelFactory;
using NNodeTrackerClient::INodeChannelFactoryPtr;

////////////////////////////////////////////////////////////////////////////////

TTransactionCounters::TTransactionCounters(const TProfiler& profiler)
{
    #define XX(name) \
        name ## Counter = profiler.Counter("/" + CamelCaseToUnderscoreCase(#name) + "s");

        XX(Transaction)
        XX(CommittedTransaction)
        XX(AbortedTransaction)
        XX(TabletSessionCommit)
        XX(SuccessfulTabletSessionCommit)
        XX(RetriedSuccessfulTabletSessionCommit)
        XX(FailedTabletSessionCommit)

    #undef XX
}

TOperationApiCounters::TOperationApiCounters(const TProfiler& profiler)
{
    #define XX(name) \
        name ## Counter = profiler.Counter("/" + CamelCaseToUnderscoreCase(#name) + "_count");

        XX(GetOperationFromArchiveTimeout)
        XX(GetOperationFromArchiveFailure)
        XX(GetOperationFromArchiveSuccess)

    #undef XX
}

TClientCounters::TClientCounters(const TProfiler& profiler)
    : TransactionCounters(profiler)
    , OperationApiCounters(profiler)
{ }

////////////////////////////////////////////////////////////////////////////////

IClientPtr CreateClient(
    IConnectionPtr connection,
    const TClientOptions& options,
    INodeMemoryTrackerPtr memoryTracker)
{
    YT_VERIFY(connection);

    return New<TClient>(std::move(connection), options, std::move(memoryTracker));
}

////////////////////////////////////////////////////////////////////////////////

TClient::TClient(
    IConnectionPtr connection,
    const TClientOptions& options,
    INodeMemoryTrackerPtr memoryTracker)
    : Connection_(std::move(connection))
    , Options_(options)
    , Logger(ApiLogger()
        .WithTag("ClientId", TGuid::Create())
        .WithTag("AuthenticatedUser", Options_.GetAuthenticatedUser()))
    , Profiler_(TProfiler("/native_client").WithTag("connection_name", Connection_->GetStaticConfig()->ConnectionName))
    , Counters_(Profiler_)
    , TypeHandlers_{
        CreateQueueConsumerTypeHandler(this),
        CreateQueueProducerTypeHandler(this),
        CreatePipelineTypeHandler(this),
        CreateChaosLeaseTypeHandler(this),
        CreateReplicatedTableReplicaTypeHandler(this),
        CreateSecondaryIndexTypeHandler(this),
        CreateReplicationCardTypeHandler(this),
        CreateReplicationCardCollocationTypeHandler(this),
        CreateChaosReplicatedTableTypeHandler(this),
        CreateChaosTableReplicaTypeHandler(this),
        CreateTableCollocationTypeHandler(this),
        CreateTabletActionTypeHandler(this),
        CreateDefaultTypeHandler(this)
    }
    , HeavyRequestMemoryUsageTracker_(WithCategory(memoryTracker, EMemoryCategory::HeavyRequest, Options_.GetAuthenticatedUser()))
    , FunctionImplCache_(BIND(CreateFunctionImplCache,
        Connection_->GetConfig()->FunctionImplCache,
        MakeWeak(this)))
    , FunctionRegistry_(BIND(CreateFunctionRegistryCache,
        Connection_->GetConfig()->FunctionRegistryCache,
        MakeWeak(this),
        Connection_->GetInvoker()))
{
    if (!Options_.User) {
        THROW_ERROR_EXCEPTION("Native connection requires non-null \"user\" parameter");
    }

    for (auto kind : TEnumTraits<EMasterChannelKind>::GetDomainValues()) {
        InitChannelsOrThrow(kind, Connection_->GetPrimaryMasterCellTag());
        for (auto cellTag : Connection_->GetSecondaryMasterCellTags()) {
            InitChannelsOrThrow(kind, cellTag);
        }
    }

    SchedulerChannel_ = WrapChannel(Connection_->GetSchedulerChannel());

    ChannelFactory_ = CreateNodeChannelFactory(
        WrapChannelFactory(Connection_->GetChannelFactory()),
        Connection_->GetNetworks());

    SchedulerOperationProxy_ = std::make_unique<TOperationServiceProxy>(GetSchedulerChannel());
    BundleControllerProxy_ = std::make_unique<NBundleController::TBundleControllerServiceProxy>(Connection_->GetBundleControllerChannel());

    TransactionManager_ = New<TTransactionManager>(
        Connection_,
        Options_.GetAuthenticatedUser());

    if (const auto& chaosCacheConfig = Connection_->GetStaticConfig()->ReplicationCardCache) {
        ChaosCacheChannel_ = NChaosClient::CreateChaosCacheChannel(Connection_, chaosCacheConfig);
    }
}

NApi::IConnectionPtr TClient::GetConnection()
{
    return Connection_;
}

const ITableMountCachePtr& TClient::GetTableMountCache()
{
    return Connection_->GetTableMountCache();
}

const NChaosClient::IReplicationCardCachePtr& TClient::GetReplicationCardCache()
{
    return Connection_->GetReplicationCardCache();
}

const ITimestampProviderPtr& TClient::GetTimestampProvider()
{
    return Connection_->GetTimestampProvider();
}

const IConnectionPtr& TClient::GetNativeConnection()
{
    return Connection_;
}

const TTransactionManagerPtr& TClient::GetTransactionManager()
{
    return TransactionManager_;
}

const TClientCounters& TClient::GetCounters() const
{
    return Counters_;
}

const IMemoryUsageTrackerPtr& TClient::GetHeavyRequestMemoryUsageTracker() const
{
    return HeavyRequestMemoryUsageTracker_;
}

IFunctionRegistryPtr TClient::GetFunctionRegistry()
{
    return FunctionRegistry_.Get();
}

TFunctionImplCachePtr TClient::GetFunctionImplCache()
{
    return FunctionImplCache_.Get();
}

const TClientOptions& TClient::GetOptions()
{
    return Options_;
}

IChannelPtr TClient::GetMasterChannelOrThrow(
    EMasterChannelKind kind,
    TCellTag cellTag)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto effectiveCellTag = (cellTag == PrimaryMasterCellTagSentinel ? Connection_->GetPrimaryMasterCellTag() : cellTag);
    if (auto channel = FindMasterChannel(kind, effectiveCellTag)) {
        return channel;
    }

    //! NB: Since clients can be spawned at random moments there is no point in subscribing to master cell directory changes,
    // but it is still necessary to try to update channels.
    InitChannelsOrThrow(kind, effectiveCellTag);
    if (auto channel = FindMasterChannel(kind, effectiveCellTag)) {
        return channel;
    }

    THROW_ERROR_EXCEPTION("Unknown master cell tag %v",
        effectiveCellTag);
}

IChannelPtr TClient::GetCypressChannelOrThrow(
    EMasterChannelKind kind,
    TCellTag cellTag)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto effectiveCellTag = (cellTag == PrimaryMasterCellTagSentinel ? Connection_->GetPrimaryMasterCellTag() : cellTag);
    if (auto channel = FindCypressChannel(kind, effectiveCellTag)) {
        return channel;
    }

    //! NB: Since clients can be spawned at random moments there is no point in subscribing to master cell directory changes,
    // but it is still necessary to try to update channels.
    InitChannelsOrThrow(kind, effectiveCellTag);

    auto channel = FindCypressChannel(kind, effectiveCellTag);
    if (!channel) {
        THROW_ERROR_EXCEPTION("Unknown master cell tag %v",
            effectiveCellTag);
    }

    return channel;
}

IChannelPtr TClient::GetCellChannelOrThrow(TCellId cellId)
{
    const auto& cellDirectory = Connection_->GetCellDirectory();
    return WrapChannel(cellDirectory->GetChannelByCellIdOrThrow(cellId));
}

IChannelPtr TClient::GetSchedulerChannel()
{
    return SchedulerChannel_;
}

const INodeChannelFactoryPtr& TClient::GetChannelFactory()
{
    return ChannelFactory_;
}

void TClient::Terminate()
{
    TransactionManager_->AbortAll();

    auto error = TError("Client terminated");

    for (auto kind : TEnumTraits<EMasterChannelKind>::GetDomainValues()) {
        for (auto [cellTag, channel] : GetMasterChannels(kind)) {
            channel->Terminate(error);
        }
        for (auto [cellTag, channel] : GetCypressChannels(kind)) {
            channel->Terminate(error);
        }
    }
    SchedulerChannel_->Terminate(error);
}

IChannelPtr TClient::FindMasterChannel(EMasterChannelKind kind, TCellTag cellTag)
{
    auto guard = ReaderGuard(MasterChannelsLock_);
    const auto& channels = MasterChannels_[kind];
    return channels.contains(cellTag) ? GetOrCrash(channels, cellTag) : nullptr;
}

TClient::TChannels TClient::GetMasterChannels(EMasterChannelKind kind)
{
    auto guard = ReaderGuard(MasterChannelsLock_);
    return MasterChannels_[kind];
}

TClient::TChannels TClient::GetCypressChannels(EMasterChannelKind kind)
{
    auto guard = ReaderGuard(CypressChannelsLock_);
    return CypressChannels_[kind];
}

IChannelPtr TClient::FindCypressChannel(EMasterChannelKind kind, TCellTag cellTag)
{
    auto guard = ReaderGuard(CypressChannelsLock_);
    const auto& channels = CypressChannels_[kind];
    return channels.contains(cellTag) ? GetOrCrash(channels, cellTag) : nullptr;
}

void TClient::InitChannelsOrThrow(EMasterChannelKind kind, TCellTag cellTag)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    {
        auto wrappedMasterChannel = WrapChannel(Connection_->GetMasterChannelOrThrow(kind, cellTag));
        auto guard = WriterGuard(MasterChannelsLock_);
        MasterChannels_[kind][cellTag] = std::move(wrappedMasterChannel);
    }

    {
        auto cypressChannel = Options_.CypressProxyChannelOverride
            ? Connection_->WrapAsCypressChannelOrThrow(Options_.CypressProxyChannelOverride, kind, cellTag)
            : Connection_->GetCypressChannelOrThrow(kind, cellTag);
        auto wrappedCypressChannel = WrapChannel(std::move(cypressChannel));
        auto guard = WriterGuard(CypressChannelsLock_);
        CypressChannels_[kind][cellTag] = std::move(wrappedCypressChannel);
    }
}

NRpc::IChannelPtr TClient::WrapChannel(NRpc::IChannelPtr channel) const
{
    channel = CreateAuthenticatedChannel(std::move(channel), Options_.GetAuthenticationIdentity());
    if (auto& wrapper = Options_.ChannelWrapper) {
        channel = wrapper(std::move(channel));
    }
    return channel;
}

NRpc::IChannelFactoryPtr TClient::WrapChannelFactory(NRpc::IChannelFactoryPtr factory) const
{
    factory = CreateAuthenticatedChannelFactory(std::move(factory), Options_.GetAuthenticationIdentity());
    if (auto& wrapper = Options_.ChannelFactoryWrapper) {
        factory = wrapper(std::move(factory));
    }
    return factory;
}

const IClientPtr& TClient::GetOperationsArchiveClient()
{
    {
        auto guard = Guard(OperationsArchiveClientLock_);
        if (OperationsArchiveClient_) {
            return OperationsArchiveClient_;
        }
    }

    auto options = NNative::TClientOptions::FromUser(OperationsClientUserName);
    auto client = Connection_->CreateNativeClient(options);

    {
        auto guard = Guard(OperationsArchiveClientLock_);
        if (!OperationsArchiveClient_) {
            OperationsArchiveClient_ = std::move(client);
        }
        return OperationsArchiveClient_;
    }
}

template <class T>
TFuture<T> TClient::Execute(
    TStringBuf commandName,
    const TTimeoutOptions& options,
    TCallback<T()> callback)
{
    return
        BIND([
            this,
            this_ = MakeStrong(this),
            commandName,
            callback = std::move(callback)
        ] {
            try {
                auto prologue = [&] {
                    YT_TLOG_DEBUG("Command started")
                        .With("Command", commandName);
                };
                auto epilogue = [&] {
                    YT_TLOG_DEBUG("Command completed")
                        .With("Command", commandName);
                };
                prologue();
                if constexpr (std::is_same_v<T, void>) {
                    callback();
                    epilogue();
                } else {
                    auto result = callback();
                    epilogue();
                    return result;
                }
            } catch (const std::exception& ex) {
                YT_TLOG_DEBUG("Command failed")
                    .With("Command", commandName)
                    .With(ex);
                throw;
            }
        })
        .AsyncVia(Connection_->GetInvoker())
        .Run()
        .WithTimeout(options.Timeout, TFutureTimeoutOptions{
            .Error = TError(NYT::EErrorCode::Timeout, "Command timed out")
                .With("command", commandName),
        });
}

void TClient::SetMutationId(const IClientRequestPtr& request, const TMutatingOptions& options)
{
    NRpc::SetMutationId(request, options.GetOrGenerateMutationId(), options.Retry);
}

TTransactionId TClient::GetTransactionId(const TTransactionalOptions& options, bool allowNullTransaction)
{
    if (!options.TransactionId) {
        if (!allowNullTransaction) {
            THROW_ERROR_EXCEPTION("A valid master transaction is required");
        }
        return {};
    }

    if (options.Ping) {
        // XXX(babenko): this is just to make a ping; shall we even support this?
        TTransactionAttachOptions attachOptions;
        attachOptions.Ping = options.Ping;
        attachOptions.PingAncestors = options.PingAncestors;
        TransactionManager_->Attach(options.TransactionId, attachOptions);
    }

    return options.TransactionId;
}

void TClient::SetTransactionId(
    const IClientRequestPtr& request,
    const TTransactionalOptions& options,
    bool allowNullTransaction)
{
    NCypressClient::SetTransactionId(request, GetTransactionId(options, allowNullTransaction));
}

void TClient::SetSuppressAccessTracking(
    const IClientRequestPtr& request,
    const TSuppressableAccessTrackingOptions& commandOptions)
{
    if (commandOptions.SuppressAccessTracking) {
        NCypressClient::SetSuppressAccessTracking(request, true);
    }
    if (commandOptions.SuppressModificationTracking) {
        NCypressClient::SetSuppressModificationTracking(request, true);
    }
    if (commandOptions.SuppressExpirationTimeoutRenewal) {
        NCypressClient::SetSuppressExpirationTimeoutRenewal(request, true);
    }
}

void TClient::SetCachingHeader(
    const IClientRequestPtr& request,
    const TMasterReadOptions& options)
{
    NApi::NNative::SetCachingHeader(request, Connection_, options);
}

void TClient::SetBalancingHeader(
    const TObjectServiceProxy::TReqExecuteBatchPtr& request,
    const TMasterReadOptions& options)
{
    NApi::NNative::SetBalancingHeader(request, Connection_, options);
}

TObjectServiceProxy TClient::CreateObjectServiceReadProxy(
    const TMasterReadOptions& options,
    TCellTag cellTag)
{
    return NObjectClient::CreateObjectServiceReadProxy(
        MakeStrong(this),
        options.ReadFrom,
        cellTag,
        Connection_->GetStickyGroupSizeCache());
}

TObjectServiceProxy TClient::CreateObjectServiceWriteProxy(
    TCellTag cellTag)
{
    return NObjectClient::CreateObjectServiceWriteProxy(
        MakeStrong(this),
        cellTag);
}

TChunkServiceProxy TClient::CreateChunkServiceWriteProxy(TCellTag cellTag)
{
    return TChunkServiceProxy(GetMasterChannelOrThrow(EMasterChannelKind::Leader, cellTag));
}

NRpc::IChannelPtr TClient::GetReadCellChannelOrThrow(const NHiveClient::TCellDescriptor& cellDescriptor)
{
    const auto& primaryPeerDescriptor = GetPrimaryTabletPeerDescriptor(cellDescriptor, NHydra::EPeerKind::Leader);
    return ChannelFactory_->CreateChannel(primaryPeerDescriptor.GetAddressOrThrow(Connection_->GetNetworks()));
}

IChannelPtr TClient::GetReadCellChannelOrThrow(TTabletCellId cellId)
{
    const auto& cellDirectory = Connection_->GetCellDirectory();
    auto cellDescriptor = cellDirectory->GetDescriptorByCellIdOrThrow(cellId);
    return GetReadCellChannelOrThrow(*cellDescriptor);
}

IChannelPtr TClient::GetHydraAdminChannelOrThrow(TCellId cellId)
{
    const auto& clockServerConfig = Connection_->GetStaticConfig()->ClockServers;
    const auto& cellDirectory = Connection_->GetCellDirectory();

    auto isClockServerCellId = [&] (TCellId cellId) {
        return clockServerConfig && clockServerConfig->CellId == cellId;
    };

    auto isHiveCellId = [&] (TCellId cellId) {
        return cellDirectory->IsCellRegistered(cellId);
    };

    auto maybeSyncCellDirectory = [&] {
        try {
            SyncCellsIfNeeded({cellId});
        } catch (const TErrorException& ex) {
            if (ex.Error().FindMatching(NHydra::EErrorCode::ReadOnly)) {
                YT_TLOG_WARNING("Skipping cell directory synchronization")
                    .With(ex);
            } else {
                throw;
            }
        }
    };

    // Currently, clock servers are configured statically and thus don't require
    // cell directory synchronization. Let's get them out of the way first.
    if (isClockServerCellId(cellId)) {
        YT_VERIFY(clockServerConfig);
        if (!clockServerConfig->Addresses) {
            THROW_ERROR_EXCEPTION("Clock server addresses are empty");
        }
        auto channel = CreatePeerChannel(clockServerConfig, Connection_->GetChannelFactory(), EPeerKind::Leader);
        return CreateRetryingChannel(clockServerConfig, std::move(channel));
    }

    maybeSyncCellDirectory();

    if (isHiveCellId(cellId)) {
        auto channel = cellDirectory->GetChannelByCellIdOrThrow(cellId);
        return CreateRetryingChannel(Connection_->GetConfig()->HydraAdminChannel, std::move(channel));
    }

    THROW_ERROR_EXCEPTION("Unknown cell %v",
        cellId);
}

TConstCellDescriptorPtr TClient::GetCellDescriptorOrThrow(TCellId cellId)
{
    const auto& cellDirectory = Connection_->GetCellDirectory();
    if (auto cellDescriptor = cellDirectory->FindDescriptorByCellId(cellId)) {
        return cellDescriptor;
    }

    WaitFor(Connection_->GetCellDirectorySynchronizer()->Sync())
        .ThrowOnError();

    return cellDirectory->GetDescriptorByCellIdOrThrow(cellId);
}

std::vector<std::string> TClient::GetCellAddressesOrThrow(NObjectClient::TCellId cellId)
{
    const auto& cellDirectory = Connection_->GetCellDirectory();
    if (cellDirectory->IsCellRegistered(cellId)) {
        std::vector<std::string> addresses;
        auto cellDescriptor = GetCellDescriptorOrThrow(cellId);
        for (const auto& peerDescriptor : cellDescriptor->Peers) {
            addresses.push_back(peerDescriptor.GetDefaultAddress());
        }
        return addresses;
    }

    auto config = Connection_->GetStaticConfig()->ClockServers;
    if (config && config->CellId == cellId) {
        if (!config->Addresses) {
            THROW_ERROR_EXCEPTION("Clock server addresses are empty");
        }
        return *config->Addresses;
    }

    THROW_ERROR_EXCEPTION("Unknown cell %v",
        cellId);
}

NApi::IClientPtr TClient::CreateRootClient()
{
    auto options = TClientOptions::FromAuthenticationIdentity(GetRootAuthenticationIdentity());
    return Connection_->CreateClient(options);
}

void TClient::ValidateSuperuserPermissions()
{
    if (!Options_.User || Options_.User == RootUserName) {
        return;
    }

    auto pathToGroupYsonList = GetUserPath(*Options_.User) + "/@member_of_closure";

    TGetNodeOptions options;
    options.SuppressTransactionCoordinatorSync = true;
    options.SuppressUpstreamSync = true;
    options.SuppressStronglyOrderedTransactionBarrier = true;
    auto groupYsonList = WaitFor(GetNode(pathToGroupYsonList, options))
        .ValueOrThrow();

    auto groups = ConvertTo<THashSet<std::string>>(groupYsonList);
    YT_TLOG_DEBUG("User group membership info received")
        .With("Name", Options_.User)
        .With("Groups", groups);

    if (!groups.contains(SuperusersGroupName)) {
        THROW_ERROR_EXCEPTION("Superuser permissions required");
    }
}

void TClient::ValidatePermissionsWithAcn(
    EAccessControlObject accessControlObjectName,
    EPermission permission)
{
    TErrorOr<TCheckPermissionResponse> response;

    auto aco = GetAccessControlObjectDescriptor(accessControlObjectName);
    auto objectPath = aco.GetPrincipalPath();

    try {
        response = DoCheckPermission(
            Options_.GetAuthenticatedUser(),
            objectPath,
            permission,
            TCheckPermissionOptions());
    } catch (const std::exception& ex) {
        YT_TLOG_ERROR("Check permission failed")
            .With(ex);
        response = TError(ex);
    }

    if (!(response.IsOK() && response.Value().Action == ESecurityAction::Allow)) {
        ValidateSuperuserPermissions();
        YT_TLOG_WARNING("There is no access control object with the necessary permissions")
            .With("Name", Options_.User)
            .With("Path", objectPath)
            .With("Permission", ToString(permission));
    }
}

TObjectId TClient::CreateObjectImpl(
    EObjectType type,
    TCellTag cellTag,
    const IAttributeDictionary& attributes,
    const TCreateObjectOptions& options)
{
    auto proxy = CreateObjectServiceWriteProxy(cellTag);
    auto batchReq = proxy.ExecuteBatch();
    batchReq->SetSuppressTransactionCoordinatorSync(true);
    SetPrerequisites(batchReq, options);

    auto req = TMasterYPathProxy::CreateObject();
    SetMutationId(req, options);
    req->set_type(ToProto(type));
    req->set_ignore_existing(options.IgnoreExisting);
    ToProto(req->mutable_object_attributes(), attributes);
    batchReq->AddRequest(req);

    auto batchRsp = WaitFor(batchReq->Invoke())
        .ValueOrThrow();
    auto rsp = batchRsp->GetResponse<TMasterYPathProxy::TRspCreateObject>(0)
        .ValueOrThrow();

    auto objectId = FromProto<TObjectId>(rsp->object_id());

    if (rsp->two_phase_creation() && options.Sync) {
        const auto& config = Connection_->GetConfig();
        bool ok = false;
        NProfiling::TWallTimer timer;
        int retryIndex = 0;
        auto lifeStage = EObjectLifeStage::CreationStarted; // just a guess
        while (true) {
            if (retryIndex > config->ObjectLifeStageCheckRetryCount) {
                break;
            }
            if (retryIndex > 0 && timer.GetElapsedTime() > config->ObjectLifeStageCheckTimeout) {
                break;
            }

            ++retryIndex;

            YT_TLOG_DEBUG("Retrieving object life stage")
                .With("ObjectId", objectId);

            auto lifeStageYson = WaitFor(GetNode(FromObjectId(objectId) + "/@life_stage", /*options*/ {}))
                .ValueOrThrow();

            lifeStage = ConvertTo<EObjectLifeStage>(lifeStageYson);

            YT_TLOG_DEBUG("Object life stage retrieved")
                .With("ObjectId", objectId)
                .With("LifeStage", lifeStage);

            if (lifeStage == EObjectLifeStage::CreationCommitted) {
                ok = true;
                break;
            }

            TDelayedExecutor::WaitForDuration(config->ObjectLifeStageCheckPeriod);
        }

        if (!ok) {
            THROW_ERROR_EXCEPTION("Failed to wait until object %v creation is committed",
                objectId)
                .With("retry_count", retryIndex)
                .With("retry_time", timer.GetElapsedTime())
                .With("last_seen_life_stage", lifeStage);
        }
    }

    return objectId;
}

TClusterMeta TClient::DoGetClusterMeta(
    const TGetClusterMetaOptions& options)
{
    auto proxy = CreateObjectServiceReadProxy(options);
    auto batchReq = proxy.ExecuteBatch();
    batchReq->SetSuppressTransactionCoordinatorSync(true);
    SetBalancingHeader(batchReq, options);

    auto masterReq = TMasterYPathProxy::GetClusterMeta();
    masterReq->set_populate_node_directory(options.PopulateNodeDirectory);
    masterReq->set_populate_cluster_directory(options.PopulateClusterDirectory);
    masterReq->set_populate_medium_directory(options.PopulateMediumDirectory);
    masterReq->set_populate_master_cache_node_addresses(options.PopulateMasterCacheNodeAddresses);
    masterReq->set_populate_timestamp_provider_node_addresses(options.PopulateTimestampProviderAddresses);
    masterReq->set_populate_features(options.PopulateFeatures);
    masterReq->set_populate_user_directory(options.PopulateUserDirectory);
    masterReq->set_populate_proxy_directory(options.PopulateProxyDirectory);
    SetCachingHeader(masterReq, options);
    batchReq->AddRequest(masterReq, "cluster_meta");

    if (options.PopulateFeatures) {
        auto schedulerOrchidReq = TYPathProxy::Get("//sys/scheduler/orchid/scheduler/supported_features");
        SetCachingHeader(schedulerOrchidReq, options);
        batchReq->AddRequest(schedulerOrchidReq, "scheduler_features");
    }

    auto batchRsp = WaitFor(batchReq->Invoke())
        .ValueOrThrow();
    auto masterRsp = batchRsp->GetResponse<TMasterYPathProxy::TRspGetClusterMeta>("cluster_meta")
        .ValueOrThrow();

    TClusterMeta meta;
    if (options.PopulateNodeDirectory) {
        meta.NodeDirectory = std::make_shared<NNodeTrackerClient::NProto::TNodeDirectory>();
        meta.NodeDirectory->Swap(masterRsp->mutable_node_directory());
    }
    if (options.PopulateClusterDirectory) {
        meta.ClusterDirectory = std::make_shared<NHiveClient::NProto::TClusterDirectory>();
        meta.ClusterDirectory->Swap(masterRsp->mutable_cluster_directory());
    }
    if (options.PopulateMediumDirectory) {
        meta.MediumDirectory = std::make_shared<NChunkClient::NProto::TMediumDirectory>();
        meta.MediumDirectory->Swap(masterRsp->mutable_medium_directory());
    }
    if (options.PopulateMasterCacheNodeAddresses) {
        meta.MasterCacheNodeAddresses = FromProto<std::vector<std::string>>(masterRsp->master_cache_node_addresses());
    }
    if (options.PopulateTimestampProviderAddresses) {
        meta.TimestampProviderAddresses = FromProto<std::vector<std::string>>(masterRsp->timestamp_provider_node_addresses());
    }
    if (options.PopulateFeatures) {
        if (masterRsp->has_features()) {
            meta.Features = ConvertTo<IMapNodePtr>(TYsonStringBuf(masterRsp->features()));
        }
        auto schedulerRspOrError = batchRsp->GetResponse<TYPathProxy::TRspGet>("scheduler_features");
        if (schedulerRspOrError.IsOK() && schedulerRspOrError.Value()->has_value()) {
            if (!meta.Features) {
                meta.Features = GetEphemeralNodeFactory()->CreateMap();
            }
            auto schedulerFeatures = ConvertTo<IMapNodePtr>(TYsonStringBuf(schedulerRspOrError.Value()->value()));
            meta.Features = PatchNode(meta.Features, schedulerFeatures)->AsMap();
        }
    }
    if (options.PopulateUserDirectory) {
        meta.UserDirectory = std::make_shared<NObjectClient::NProto::TUserDirectory>();
        meta.UserDirectory->Swap(masterRsp->mutable_user_directory());
    }
    if (options.PopulateProxyDirectory) {
        meta.ProxyDirectory = ConvertTo<IMapNodePtr>(TYsonStringBuf(masterRsp->proxy_directory()));
        meta.ProxyDirectoryVersion = masterRsp->proxy_directory_version();
    }
    return meta;
}

void TClient::DoCheckClusterLiveness(
    const TCheckClusterLivenessOptions& options)
{
    if (options.IsCheckTrivial()) {
        THROW_ERROR_EXCEPTION("No liveness check methods specified");
    }

    TMasterReadOptions masterReadOptions;
    std::vector<TFuture<TObjectServiceProxy::TRspExecuteBatchPtr>> futures;

    std::optional<int> bundleCheckSubrequestIndex;

    // Requests to primary master.
    if (options.CheckCypressRoot || options.CheckTabletCellBundle) {
        auto proxy = CreateObjectServiceReadProxy(masterReadOptions);
        auto batchReq = proxy.ExecuteBatch();

        if (options.CheckCypressRoot) {
            auto req = TYPathProxy::List("/");
            req->set_limit(1);
            batchReq->AddRequest(req);
        }

        if (auto bundleName = options.CheckTabletCellBundle) {
            bundleCheckSubrequestIndex = batchReq->GetSize();
            auto req = TYPathProxy::Get("//sys/tablet_cell_bundles/" + ToYPathLiteral(*bundleName) + "/@health");
            batchReq->AddRequest(req);
        }

        futures.push_back(batchReq->Invoke());
    }

    // Requests to secondary masters.
    if (options.CheckSecondaryMasterCells) {
        for (auto secondaryCellTag : Connection_->GetSecondaryMasterCellTags()) {
            auto proxy = CreateObjectServiceReadProxy(masterReadOptions, secondaryCellTag);
            auto batchReq = proxy.ExecuteBatch();

            auto req = TYPathProxy::List("/");
            req->set_limit(1);
            batchReq->AddRequest(req);

            futures.push_back(batchReq->Invoke());
        }
    }

    auto batchResponses = WaitFor(AllSucceeded(std::move(futures))
        .WithTimeout(Connection_->GetConfig()->ClusterLivenessCheckTimeout, TFutureTimeoutOptions{
            .Error = TError(NApi::EErrorCode::ClusterLivenessCheckFailed,
                "Cluster liveness request timed out")
        }))
        .ValueOrThrow();

    for (const auto& batchResponse : batchResponses) {
        for (int responseIndex = 0; responseIndex < batchResponse->GetResponseCount(); ++responseIndex) {
            const auto& responseOrError = batchResponse->GetResponse(responseIndex);
            if (!responseOrError.IsOK()) {
                THROW_ERROR_EXCEPTION(NApi::EErrorCode::ClusterLivenessCheckFailed,
                    "Cluster liveness subrequest failed")
                    .With(TError(responseOrError));
            }
        }
    }

    if (bundleCheckSubrequestIndex) {
        auto bundleCheckSubresponse = batchResponses[0]->GetResponse<TYPathProxy::TRspGet>(*bundleCheckSubrequestIndex)
            .Value();
        auto health = ConvertTo<ETabletCellHealth>(TYsonString(bundleCheckSubresponse->value()));
        if (health != ETabletCellHealth::Good && health != ETabletCellHealth::Degraded) {
            THROW_ERROR_EXCEPTION(NApi::EErrorCode::ClusterLivenessCheckFailed,
                "Tablet cell bundle health subrequest failed")
                .With("bundle_name", *options.CheckTabletCellBundle)
                .With("bundle_health", health);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

TFuture<NYson::TYsonString> TClient::GetConnectionOrchidValue(
    const NApi::TGetConnectionOrchidValueOptions& options)
{
    return AsyncYPathGet(Connection_->GetOrchidService(), options.Path);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NApi::NNative
