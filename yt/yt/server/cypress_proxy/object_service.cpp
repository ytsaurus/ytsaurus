#include "object_service.h"

#include "private.h"

#include "actions.h"
#include "bootstrap.h"
#include "ban_service.h"
#include "cypress_proxy_service_base.h"
#include "dynamic_config_manager.h"
#include "helpers.h"
#include "master_connector.h"
#include "path_resolver.h"
#include "per_user_and_workload_request_queue_provider.h"
#include "response_keeper.h"
#include "sequoia_service.h"
#include "sequoia_session.h"
#include "user_directory.h"
#include "user_directory_synchronizer.h"

#include <yt/yt/server/lib/cypress_proxy/config.h>

#include <yt/yt/server/lib/object_server/helpers.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/connection.h>
#include <yt/yt/ytlib/api/native/options.h>
#include <yt/yt/ytlib/api/native/two_phase_table_operation.h>

#include <yt/yt/ytlib/cell_master_client/cell_directory.h>

#include <yt/yt/ytlib/cypress_client/rpc_helpers.h>

#include <yt/yt/ytlib/cypress_client/proto/rpc.pb.h>

#include <yt/yt/ytlib/distributed_throttler/distributed_throttler.h>

#include <yt/yt/ytlib/object_client/master_ypath_proxy.h>
#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/ytlib/object_client/proto/object_ypath.pb.h>

#include <yt/yt/ytlib/sequoia_client/client_cache.h>
#include <yt/yt/ytlib/sequoia_client/prerequisite_revision.h>
#include <yt/yt/ytlib/sequoia_client/transaction_service_proxy.h>

#include <yt/yt/ytlib/tablet_client/proto/master_tablet_service.pb.h>

#include <yt/yt/ytlib/transaction_client/helpers.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/ytree/ypath_detail.h>

#include <library/cpp/iterator/zip.h>

namespace NYT::NCypressProxy {

using namespace NApi;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NCypressClient::NProto;
using namespace NDistributedThrottler;
using namespace NObjectClient;
using namespace NSequoiaClient;
using namespace NTransactionClient;
using namespace NRpc;
using namespace NYTree;

using NYT::FromProto;
using NYT::ToProto;
using NSequoiaClient::TRawYPath;

////////////////////////////////////////////////////////////////////////////////

class TObjectService
    : public IObjectService
    , public TCypressProxyServiceBase
{
public:
    explicit TObjectService(IBootstrap* bootstrap)
        : TCypressProxyServiceBase(
            bootstrap,
            bootstrap->GetInvoker("ObjectService"),
            TObjectServiceProxy::GetDescriptor(),
            CypressProxyLogger(),
            TServiceOptions{
                .Authenticator = bootstrap->GetNativeAuthenticator(),
            })
        , Connection_(bootstrap->GetNativeConnection())
        , ThrottlerFactory_(bootstrap->CreateDistributedThrottlerFactory(
            GetDynamicConfig()->DistributedThrottler,
            bootstrap->GetControlInvoker(),
            "/cypress_proxy/object_service",
            CypressProxyLogger(),
            CypressProxyProfiler()
                .WithDefaultDisabled()
                .WithSparse()
                .WithPrefix("/distributed_throttler")))
        , RequestQueueProvider_(New<TExecuteRequestQueueProvider>(
            CreateReconfigurationCallback(bootstrap, ThrottlerFactory_),
            /*owner*/ this))
    {
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Execute)
            .SetQueueSizeLimit(10'000)
            .SetConcurrencyLimit(100'000)
            .SetRequestQueueProvider(RequestQueueProvider_));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Mount)
            .SetHeavy(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Unmount)
            .SetHeavy(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Remount)
            .SetHeavy(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Freeze)
            .SetHeavy(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Unfreeze)
            .SetHeavy(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(Reshard)
            .SetHeavy(true));
        RegisterMethod(RPC_SERVICE_METHOD_DESC(TwoPhaseAlter)
            .SetHeavy(true));

        DeclareServerFeature(EMasterFeature::Portals);
        DeclareServerFeature(EMasterFeature::PortalExitSynchronization);
        DeclareServerFeature(EMasterFeature::AlterTable2PC);

        const auto& userDirectorySynchronizer = bootstrap->GetUserDirectorySynchronizer();
        userDirectorySynchronizer->SubscribeUserDescriptorUpdated(
            BIND_NO_PROPAGATE(&TObjectService::OnUserDirectoryUpdated, MakeWeak(this)));

        const auto& configManager = Bootstrap_->GetDynamicConfigManager();
        configManager->SubscribeAfterConfigChanged(BIND_NO_PROPAGATE(&TObjectService::OnDynamicConfigChanged, MakeWeak(this)));
    }

    IServicePtr GetService() override
    {
        return MakeStrong(this);
    }

    bool IsUp(const TCtxDiscoverPtr& /*context*/) override
    {
        return Bootstrap_->GetMasterConnector()->IsUp();
    }

    TObjectServiceDynamicConfigPtr GetDynamicConfig() const
    {
        return Bootstrap_->GetDynamicConfigManager()->GetConfig()->ObjectService;
    }

private:
    DECLARE_RPC_SERVICE_METHOD(NObjectClient::NProto, Execute);

    // COMPAT(danilalexeev)
    DECLARE_RPC_SERVICE_METHOD(NTabletClient::NProto, Mount);
    DECLARE_RPC_SERVICE_METHOD(NTabletClient::NProto, Unmount);
    DECLARE_RPC_SERVICE_METHOD(NTabletClient::NProto, Remount);
    DECLARE_RPC_SERVICE_METHOD(NTabletClient::NProto, Freeze);
    DECLARE_RPC_SERVICE_METHOD(NTabletClient::NProto, Unfreeze);
    DECLARE_RPC_SERVICE_METHOD(NTabletClient::NProto, Reshard);
    DECLARE_RPC_SERVICE_METHOD(NTabletClient::NProto, TwoPhaseAlter);

    template <NNative::CTwoPhaseTableRequest TRequest>
    void ExecuteTwoPhaseTableOperation(
        const auto& context,
        TTypedServiceRequest<TRequest>* request,
        TStringBuf action)
    {
        auto path = NYPath::TYPath(GetRequestTargetYPath(context->GetRequestHeader()));
        context->AnnotateRequest()
            .With("Path", path);

        auto clientOptions = NNative::TClientOptions::FromAuthenticationIdentity(
            context->GetAuthenticationIdentity());
        auto client = Connection_->CreateNativeClient(clientOptions);

        auto proxy = TObjectServiceProxy::FromDirectMasterChannel(
            client->GetMasterChannelOrThrow(EMasterChannelKind::Follower));
        auto target = [&] {
            if constexpr (std::same_as<TRequest, NTabletClient::NProto::TReqTwoPhaseAlter>) {
                return NNative::ResolveTwoPhaseTableOperationTarget(
                    &proxy,
                    path,
                    /*allowSequoia*/ false,
                    EMasterFeature::AlterTable2PC);
            } else {
                return NNative::ResolveTwoPhaseTableOperationTarget(&proxy, path);
            }
        }();
        // TODO(danilalexeev): Add Sequoia bundle |use| and table |mount| permission checks
        // for Sequoia nodes.
        NNative::ExecuteTwoPhaseTableOperationViaMaster<TRequest>(client, target, action, request);
        context->Reply();
    }

    const NNative::IConnectionPtr Connection_;

    class TExecuteRequestQueueProvider
        : public TPerUserAndWorkloadRequestQueueProvider
    {
    public:
        TExecuteRequestQueueProvider(
            TReconfigurationCallback reconfigurationCallback,
            TObjectService* owner)
            : TPerUserAndWorkloadRequestQueueProvider(std::move(reconfigurationCallback))
            , Owner_(owner)
        { }

        void UpdateTotalLimits(const TUserDirectoryPtr& userDirectory)
        {
            THashMap<TThrottlerId, std::optional<double>> newTotalLimits;
            for (const auto& [name, descriptor] : userDirectory->GetNameOrAliasToUserDescriptor()) {
                auto readKey = GetRequestQueueNameForKey({name, EUserWorkloadType::Read});
                auto readThrottlerId = GetDistributedWeightThrottlerId(readKey);
                std::optional<double> limit = descriptor->ReadRequestRateLimit
                    ? std::optional(static_cast<double>(*descriptor->ReadRequestRateLimit))
                    : std::nullopt;
                EmplaceOrCrash(newTotalLimits, std::move(readThrottlerId), limit);

                auto writeKey = GetRequestQueueNameForKey({name, EUserWorkloadType::Write});
                auto writeThrottlerId = GetDistributedWeightThrottlerId(writeKey);
                limit = descriptor->WriteRequestRateLimit
                    ? std::optional(static_cast<double>(*descriptor->WriteRequestRateLimit))
                    : std::nullopt;
                EmplaceOrCrash(newTotalLimits, std::move(writeThrottlerId), limit);
            }

            Owner_->ThrottlerFactory_->UpdateTotalLimits(newTotalLimits);
        }

    private:
        TObjectService* const Owner_;

        TRequestQueuePtr CreateQueueForKey(const TKey& userNameAndWorkloadType) override
        {
            const auto& throttlerConfig = userNameAndWorkloadType.second == EUserWorkloadType::Read
                ? Owner_->GetDynamicConfig()->DefaultPerUserReadRequestWeightThrottler
                : Owner_->GetDynamicConfig()->DefaultPerUserWriteRequestWeightThrottler;
            auto queueName = GetRequestQueueNameForKey(userNameAndWorkloadType);
            auto throttlerId = GetDistributedWeightThrottlerId(queueName);

            return NRpc::CreateRequestQueue(
                queueName,
                userNameAndWorkloadType,
                // Bytes throttling is not supported.
                CreateNamedReconfigurableThroughputThrottler(
                    InfiniteRequestThrottlerConfig,
                    "BytesThrottler",
                    CypressProxyLogger()),
                Owner_->ThrottlerFactory_->GetOrCreateThrottler(
                    throttlerId,
                    throttlerConfig));
        }
    };

    const IDistributedThrottlerFactoryPtr ThrottlerFactory_;
    const TIntrusivePtr<TExecuteRequestQueueProvider> RequestQueueProvider_;

    class TExecuteSession;
    using TExecuteSessionPtr = TIntrusivePtr<TExecuteSession>;

    static TPerUserAndWorkloadRequestQueueProvider::TReconfigurationCallback CreateReconfigurationCallback(
        IBootstrap* bootstrap,
        IDistributedThrottlerFactoryPtr throttlerFactory)
    {
        return BIND([
            bootstrap,
            throttlerFactory = std::move(throttlerFactory)
        ] (const TPerUserAndWorkloadRequestQueueProvider::TKey& userNameAndWorkloadType, const TRequestQueuePtr& queue)
        {
            const auto& dynamicConfig = bootstrap->GetDynamicConfigManager()->GetConfig()->ObjectService;
            if (!dynamicConfig->EnablePerUserRequestWeightThrottling) {
                queue->ConfigureWeightThrottler(nullptr);
                queue->SetQueueSizeLimit(std::nullopt);
                return;
            }

            const auto& userDirectory = bootstrap->GetUserDirectory();
            const auto descriptor = userDirectory->FindUserByName(userNameAndWorkloadType.first);
            if (!descriptor) {
                return;
            }

            auto limit = GetUserRequestRateLimit(*descriptor, userNameAndWorkloadType.second);
            auto newConfig = TThroughputThrottlerConfig::Create(limit);
            queue->ConfigureWeightThrottler(newConfig);
            queue->SetQueueSizeLimit(descriptor->QueueSizeLimit);

            // We utilize the fact that #GetOrCreateThrottler keeps #TWrappedThrottler pointers valid,
            // including the one inside the request queue.
            // TODO(danilalexeev): Implement public methods to explicitly set request queue's throttlers.
            auto queueName = GetRequestQueueNameForKey(userNameAndWorkloadType);
            auto throttlerId = GetDistributedWeightThrottlerId(queueName);
            throttlerFactory->GetOrCreateThrottler(throttlerId, newConfig);
        });
    }

    void OnUserDirectoryUpdated(const std::vector<std::string>& users)
    {
        for (const auto& userName : users) {
            RequestQueueProvider_->ReconfigureQueue({userName, EUserWorkloadType::Read});
            RequestQueueProvider_->ReconfigureQueue({userName, EUserWorkloadType::Write});
        }

        RequestQueueProvider_->UpdateTotalLimits(Bootstrap_->GetUserDirectory());
    }

    void OnDynamicConfigChanged(const TCypressProxyDynamicConfigPtr& oldConfig)
    {
        const auto& oldObjectServiceConfig = oldConfig->ObjectService;
        const auto& newObjectServiceConfig = Bootstrap_->GetDynamicConfigManager()->GetConfig()->ObjectService;

        ThrottlerFactory_->Reconfigure(newObjectServiceConfig->DistributedThrottler);

        // Request queue provider's default configs are irrelevant in case of
        // distributed throttler, but we set it anyway here just in case.
        RequestQueueProvider_->UpdateDefaultConfigs({
            newObjectServiceConfig->DefaultPerUserWriteRequestWeightThrottler,
            /*BytesThrottlerConfig*/ InfiniteRequestThrottlerConfig});

        if (newObjectServiceConfig->EnablePerUserRequestWeightThrottling != oldObjectServiceConfig->EnablePerUserRequestWeightThrottling) {
            RequestQueueProvider_->UpdateThrottlingEnabledFlags(
                newObjectServiceConfig->EnablePerUserRequestWeightThrottling,
                /*enableBytesThrottling*/ false);
            RequestQueueProvider_->ReconfigureAllQueues();

            YT_TLOG_DEBUG("Per-user request weight throttling toggled")
                .With("Enabled", newObjectServiceConfig->EnablePerUserRequestWeightThrottling);
        }
    }
};

using TObjectServicePtr = TIntrusivePtr<TObjectService>;

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(ERequestTarget,
    (Undetermined)
    (None) // Request is already executed or parse error occurred.
    (Master)
    (Sequoia)
);

////////////////////////////////////////////////////////////////////////////////

class TObjectService::TExecuteSession
    : public TRefCounted
{
public:
    TExecuteSession(
        TObjectServicePtr owner,
        TCtxExecutePtr rpcContext,
        TCellTag targetCellTag,
        EMasterChannelKind masterChannelKind)
        : Owner_(std::move(owner))
        , RpcContext_(std::move(rpcContext))
        , AuthenticationIdentity_(GetCurrentAuthenticationIdentity())
        , TargetCellTag_(targetCellTag)
        , MasterChannelKind_(masterChannelKind)
        , ForceUseTargetCellTag_(
            targetCellTag != Owner_->Connection_->GetPrimaryMasterCellTag())
        , DynamicConfig_(Owner_->GetDynamicConfig())
        , Logger(Owner_->Logger.WithTag("RequestId", RpcContext_->GetRequestId()))
    { }

    void Run()
    {
        try {
            GuardedRun();
        } catch (const std::exception& ex) {
            Reply(TError(ex));
        }
    }

private:
    const TObjectServicePtr Owner_;
    const TCtxExecutePtr RpcContext_;
    const TAuthenticationIdentity AuthenticationIdentity_;

    const TCellTag TargetCellTag_;
    const EMasterChannelKind MasterChannelKind_;

    // If client's request is annotated with non-primary master cell tag client
    // already knows where its requests should be forwarded to. For such
    // requests Sequoia resolve should not affect the choice of master cell.
    //
    // The typical case is requesting chunk owner attributes from external
    // master cell: Sequoia can resolve object ID but can only forward it to
    // object's native cell.
    const bool ForceUseTargetCellTag_;

    struct TSubrequest
    {
        int Index;

        TSharedRefArray RequestMessage;
        std::optional<NRpc::NProto::TRequestHeader> RequestHeader;

        ERequestTarget Target = ERequestTarget::Undetermined;
        bool IsSequoiaFallback = false;

        // If request was resolved in Sequoia and forwared to master server then
        // "No such object" error should be retriable to allow the following use
        // case:
        //
        // First client:
        //   now = datetime.now()
        //   while True:
        //     creation_time = get("//my/node/@creation_time")
        //     if creation_time >= now:
        //       break
        //
        // Second client:
        //   move("//my/node_tmp", "//my/node", force=True)
        TNodeId ResolvedNodeId;

        bool IsResolved() const
        {
            return static_cast<bool>(ResolvedNodeId);
        }
    };
    std::vector<TSubrequest> Subrequests_;

    const TObjectServiceDynamicConfigPtr DynamicConfig_;

    const NLogging::TLogger Logger;

    void GuardedRun()
    {
        ValidateUserNotBanned();
        ParseSubrequests();

        if (!DynamicConfig_->AllowBypassMasterResolve) {
            PredictNonMaster();
            InvokeMasterRequests(/*beforeSequoiaResolve*/ true);
        } else {
            PredictNonSequoia();
        }

        InvokeSequoiaRequests();
        InvokeMasterRequests(/*beforeSequoiaResolve*/ false);

        Reply();
    }

    void ValidateUserNotBanned()
    {
        const auto& user = AuthenticationIdentity_.User;
        if (Owner_->Bootstrap_->GetBanService()->IsBanned(user)) {
            THROW_ERROR_EXCEPTION(
                NSecurityClient::EErrorCode::UserBanned,
                "User %Qv is banned",
                user);
        }
    }

    void ParseSubrequests()
    {
        const auto& request = RpcContext_->Request();
        const auto& attachments = RpcContext_->RequestAttachments();

        auto subrequestCount = request.part_counts_size();
        Subrequests_.resize(subrequestCount);

        int currentPartIndex = 0;
        std::optional<bool> mutating;
        for (int index = 0; index < subrequestCount; ++index) {
            auto& subrequest = Subrequests_[index];
            subrequest.Index = index;

            auto partCount = request.part_counts(index);
            TSharedRefArrayBuilder messageBuilder(partCount);
            for (int partIndex = 0; partIndex < partCount; ++partIndex) {
                messageBuilder.Add(attachments[currentPartIndex++]);
            }
            subrequest.RequestMessage = messageBuilder.Finish();

            // NB: request header is parsed twice for each subrequest: first
            // time to predict if it should be handled by master and second time
            // on sequoia service context creation. We consider such overhead
            // insignificant.
            auto& header = subrequest.RequestHeader.emplace();
            if (!TryParseRequestHeader(subrequest.RequestMessage, &header)) {
                THROW_ERROR_EXCEPTION(
                    NRpc::EErrorCode::ProtocolError,
                    "Could not parse subrequest header")
                    .With("subrequest_index", index);
            }

            if (RpcContext_->IsRetry()) {
                header.set_retry(true);
            }

            auto* ypathExt = header.MutableExtension(NYTree::NProto::TYPathHeaderExt::ypath_header_ext);

            // Store original path.
            if (!ypathExt->has_original_target_path()) {
                ypathExt->set_original_target_path(ypathExt->target_path());
            }

            if (ypathExt->original_additional_paths_size() == 0) {
                *ypathExt->mutable_original_additional_paths() = ypathExt->additional_paths();
            }

            auto mutatingSubrequest = ypathExt->mutating();

            YT_TLOG_DEBUG("Parsed subrequest")
                .With("Method", header.method())
                .With("TargetPath", ypathExt->target_path())
                .With("TransactionId", GetTransactionId(header))
                .With("Mutating", mutatingSubrequest)
                .WithIf(mutatingSubrequest, "MutationId", NRpc::GetMutationId(header))
                .With("Retry", header.retry());

            if (!mutating.has_value()) {
                mutating = mutatingSubrequest;
            }

            if (mutating != mutatingSubrequest) {
                YT_TLOG_ALERT("Batch request contains both mutating and non-mutating subrequests");
            }
        }
    }

    void PredictNonSequoia()
    {
        for (auto& subrequest : Subrequests_) {
            // NB: it's not just an optimization. On master startup cluster
            // directory is synchronized via GetClusterMeta request. This
            // request cannot be sent to Sequoia since Sequoia transactions
            // don't work until cluster directory contains Ground cluster.
            if (subrequest.RequestHeader->method() == "GetClusterMeta") {
                subrequest.Target = ERequestTarget::Master;
            }
        }
    }

    void PredictNonMaster()
    {
        for (int index = 0; index < std::ssize(Subrequests_); ++index) {
            auto& subrequest = Subrequests_[index];

            YT_VERIFY(subrequest.RequestHeader);
            YT_VERIFY(subrequest.Target == ERequestTarget::Undetermined);

            // '&' at the begin of YPath means suppression of redirect to
            // object's native cell.
            if (auto path = GetRequestTargetYPath(*subrequest.RequestHeader); path && !path.StartsWith("&")) {
                auto rootDesignator = GetRootDesignator(GetRequestTargetYPath(*subrequest.RequestHeader)).first;
                // Don't bother master server with Sequoia object IDs, check IDs
                // in Sequoia tables first.
                if (const auto* objectId = std::get_if<TObjectId>(&rootDesignator)) {
                    if (*objectId && IsSequoiaId(*objectId) && IsVersionedType(TypeFromId(*objectId))) {
                        subrequest.Target = ERequestTarget::Sequoia;
                        continue;
                    }
                }
            }

            if (subrequest.RequestHeader->method() == "CreateObject") {
                auto context = CreateSequoiaServiceContext(subrequest.RequestMessage);
                auto reqCreateObject = TryParseReqCreateObject(context);
                if (!reqCreateObject) {
                    // Parse failure.
                    subrequest.Target = ERequestTarget::None;
                    ReplyOnSubrequest(index, context->GetResponseMessage());
                    continue;
                }

                if (reqCreateObject->Type == EObjectType::SecondaryIndex) {
                    auto tableId = reqCreateObject->ExplicitAttributes->Get<TObjectId>("table_id", NullObjectId);
                    if (IsSequoiaId(tableId)) {
                        subrequest.Target = ERequestTarget::Sequoia;
                    }
                }
            } else if (subrequest.RequestHeader->method() == "Create") {
                auto context = CreateSequoiaServiceContext(subrequest.RequestMessage);
                auto reqCreate = TryParseReqCreate(context);
                if (!reqCreate) {
                    // Parse failure.
                    subrequest.Target = ERequestTarget::None;
                    ReplyOnSubrequest(index, context->GetResponseMessage());
                    continue;
                }

                if (reqCreate->Type == EObjectType::Rootstock) {
                    subrequest.Target = ERequestTarget::Sequoia;
                }
            }
        }
    }

    void InvokeMasterRequests(bool beforeSequoiaResolve)
    {
        // Collect subrequest for each master cell.
        THashMap<TCellTag, std::vector<int>> cellTagToSubrequestIndices;
        for (int index = 0; index < std::ssize(Subrequests_); ++index) {
            const auto& subrequest = Subrequests_[index];
            auto target = Subrequests_[index].Target;

            if (target != ERequestTarget::Undetermined && target != ERequestTarget::Master) {
                // Request is either executed or should be executed in Sequoia.
                continue;
            }

            auto cellTag = TargetCellTag_;
            if (subrequest.IsResolved() && !ForceUseTargetCellTag_) {
                cellTag = CellTagFromId(subrequest.ResolvedNodeId);
            }

            cellTagToSubrequestIndices[cellTag].push_back(index);
        }

        if (cellTagToSubrequestIndices.empty()) {
            return;
        }

        struct TMasterRequestInfo
        {
            TCellTag CellTag;
            TRange<int> SubrequestIndices;
        };
        std::vector<TMasterRequestInfo> requestInfos;
        requestInfos.reserve(cellTagToSubrequestIndices.size());
        std::vector<TFuture<TObjectServiceProxy::TRspExecutePtr>> responseFutures;
        responseFutures.reserve(cellTagToSubrequestIndices.size());
        for (const auto& [cellTag, subrequestIndices] : cellTagToSubrequestIndices) {
            requestInfos.push_back({cellTag, subrequestIndices});
            responseFutures.push_back(InvokeMasterRequestsToCell(subrequestIndices, cellTag));
        }

        auto responses = WaitFor(AllSet(std::move(responseFutures)))
            // On unexpected error, just reply to the client.
            .ValueOrThrow();

        for (const auto& [response, requestInfo] : Zip(responses, requestInfos)) {
            if (!response.IsOK()) {
                if (requestInfo.SubrequestIndices.size() == Subrequests_.size()) {
                    // In case of batch-level error it should be propagated to
                    // the client iff batch wasn't split into smaller batches
                    // during execution. Rationale: if Sequoia wasn't affected
                    // by this request it should be processed as if there is no
                    // Sequoia nor Cypress proxies.
                    THROW_ERROR response;
                }

                if (!IsRetriableBatchLevelError(response)) {
                    THROW_ERROR response;
                }

                auto responseMessage = CreateErrorResponseMessage(
                    TError(
                        NSequoiaClient::EErrorCode::SequoiaRetriableError,
                        "Error communicating with master cell %v",
                        requestInfo.CellTag)
                        .With(std::move(response)));
                ReplyOnSubrequests(requestInfo.SubrequestIndices, responseMessage);
            } else {
                HandleMasterResponse(beforeSequoiaResolve, requestInfo.SubrequestIndices, response.Value());
            }
        }
    }

    TFuture<TObjectServiceProxy::TRspExecutePtr> InvokeMasterRequestsToCell(
        TRange<int> subrequestIndices,
        TCellTag cellTag)
    {
        const auto& masterCellDirectory = Owner_->Connection_->GetMasterCellDirectory();
        auto nonRetryingMasterChannel = masterCellDirectory->GetNonRetryingMasterChannelOrThrow(MasterChannelKind_, cellTag);
        auto proxy = TObjectServiceProxy::FromDirectMasterChannel(std::move(nonRetryingMasterChannel));

        auto masterRequest = proxy.Execute();

        // Copy request.
        masterRequest->CopyFrom(RpcContext_->Request());

        // Copy authentication identity.
        SetAuthenticationIdentity(masterRequest, RpcContext_->GetAuthenticationIdentity());

        // Copy some header fields.
        masterRequest->SetRetry(RpcContext_->RequestHeader().retry());

        if (auto mutationId = RpcContext_->GetMutationId()) {
            masterRequest->SetMutationId(mutationId);
        }

        if (auto startTime = RpcContext_->GetStartTime()) {
            masterRequest->Header().set_start_time(ToProto(*startTime));
        }

        if (RpcContext_->GetTimeout().has_value()) {
            masterRequest->SetTimeout(
                NObjectServer::ComputeForwardingTimeout(
                    *RpcContext_->GetTimeout(),
                    RpcContext_->GetStartTime(),
                    DynamicConfig_->ForwardedRequestTimeoutReserve));
        }

        // Copy some header extensions.
        auto copyHeaderExtension = [&] (auto tag) {
            if (RpcContext_->RequestHeader().HasExtension(tag)) {
                const auto& ext = RpcContext_->RequestHeader().GetExtension(tag);
                masterRequest->Header().MutableExtension(tag)->CopyFrom(ext);
            }
        };
        copyHeaderExtension(NObjectClient::NProto::TMulticellSyncExt::multicell_sync_ext);
        copyHeaderExtension(NRpc::NProto::TCustomMetadataExt::custom_metadata_ext);
        copyHeaderExtension(NRpc::NProto::TBalancingExt::balancing_ext);
        copyHeaderExtension(NRpc::NProto::TCredentialsExt::credentials_ext);
        copyHeaderExtension(NObjectClient::NProto::TPrerequisitesExt::prerequisites_ext);
        copyHeaderExtension(NRpc::NProto::TRequestHeader::tracing_ext);

        // Fill request with non-Sequoia requests.
        masterRequest->clear_part_counts();

        for (auto index : subrequestIndices) {
            const auto& subrequest = Subrequests_[index];
            const auto& requestMessage = subrequest.RequestMessage;
            masterRequest->add_part_counts(requestMessage.size());
            masterRequest->Attachments().insert(
                masterRequest->Attachments().end(),
                requestMessage.Begin(),
                requestMessage.End());
        }

        auto responseFuture = masterRequest->Invoke();
        YT_TLOG_DEBUG("Some subrequests are forwarded to master cell")
            .With("TargetCellTag", cellTag)
            .With("OriginRequestId", RpcContext_->GetRequestId())
            .With("ForwardedRequestId", masterRequest->GetRequestId())
            .With("SubrequestIndices", MakeFormattableView(subrequestIndices, TDefaultFormatter{}));
        return responseFuture;
    }

    bool IsRetriableBatchLevelError(const TError& error)
    {
        const TError* effectiveError = &error;
        if (error.GetCode() == NObjectClient::EErrorCode::ForwardedRequestFailed &&
            !error.InnerErrors().empty())
        {
            effectiveError = &error.InnerErrors().front();
        }

        // On the client's side every batch request should retry
        // SequoiaRetriableError and RequestQueueSizeLimitExceeded for
        // individual subrequests similar to backoff alarms.
        // TODO(kvk1920): don't wrap RequestQueueSizeLimitExceeded since its
        // retriability may be different from SequoiaRetriableError.
        return
            IsRetriableError(*effectiveError) ||
            IsRetriableObjectServiceError(/*attempt*/ 0, *effectiveError) ||
            effectiveError->GetCode() == NSecurityClient::EErrorCode::RequestQueueSizeLimitExceeded;
    }

    void HandleMasterResponse(
        bool beforeSequoiaResolve,
        TRange<int> subrequestIndices,
        const TObjectServiceProxy::TRspExecutePtr& masterResponse)
    {
        THashSet<int> subrequestsWithoutResponse(subrequestIndices.begin(), subrequestIndices.end());

        int currentPartIndex = 0;
        for (const auto& subresponse : masterResponse->subresponses()) {
            auto partCount = subresponse.part_count();
            auto partsRange = TRange<TSharedRef>(
                masterResponse->Attachments().begin() + currentPartIndex,
                masterResponse->Attachments().begin() + currentPartIndex + partCount);
            currentPartIndex += partCount;

            auto index = subrequestIndices[subresponse.index()];
            subrequestsWithoutResponse.erase(index);

            TSharedRefArray subresponseMessage(partsRange, TSharedRefArray::TMoveParts{});

            if (beforeSequoiaResolve) {
                if (RewriteSubrequestTargetIfRejectedByMaster(index, subresponseMessage)) {
                    YT_TLOG_DEBUG("Subrequest was rejected by master server in favor of Sequoia")
                        .With("SubrequestIndex", index);
                    continue;
                }
            } else {
                auto [patchedMessage, originalError] = WrapRetriableResolveError(index, subresponseMessage);
                if (patchedMessage) {
                    YT_TLOG_DEBUG("Possible Sequoia resolve miss encountered; marking it as retriable")
                        .With("SubrequestIndex", index)
                        .With("SequoiaObjectId", Subrequests_[index].ResolvedNodeId)
                        .With(originalError);
                    // See comment next to |TSubrequest::TResolvedNodeId|.
                    subresponseMessage = std::move(patchedMessage);
                }
            }

            Subrequests_[index].Target = ERequestTarget::None;

            // TODO(banbenko, kvk1920): Currently this is only filled for requests forwarded to masters.
            // Handle Sequoia requests as well!
            auto revision = FromProto<NHydra::TRevision>(subresponse.revision());
            ReplyOnSubrequest(index, std::move(subresponseMessage), revision);
        }

        for (int index : subrequestsWithoutResponse) {
            // In case of backoff alarm master can omit response for some
            // subrequests. Such subrequests shouldn't be invoked in Sequoia.
            Subrequests_[index].Target = ERequestTarget::None;
        }

        for (int uncertainIndex : masterResponse->uncertain_subrequest_indexes()) {
            RpcContext_->Response().add_uncertain_subrequest_indexes(subrequestIndices[uncertainIndex]);
        }
    }

    bool RewriteSubrequestTargetIfRejectedByMaster(
        int subrequestIndex,
        const TSharedRefArray& responseMessage)
    {
        auto header = ParseResponseHeader(subrequestIndex, responseMessage);
        if (!header.has_error()) {
            return false;
        }

        auto error = FromProto<TError>(header.error());
        auto involvesSequoiaError = error
            .FindMatching(NObjectClient::EErrorCode::RequestInvolvesSequoia);

        if (involvesSequoiaError) {
            auto& subrequest = Subrequests_[subrequestIndex];
            subrequest.Target = ERequestTarget::Sequoia;
            subrequest.IsSequoiaFallback = true;
            RewriteSequoiaRequestTargetPath(&subrequest, *involvesSequoiaError);
        }

        return involvesSequoiaError.has_value();
    }

    void RewriteSequoiaRequestTargetPath(
        TSubrequest* subrequest,
        const TError& error)
    {
        const auto& attributes = error.Attributes();

        auto rootstockPath = attributes.Find<NYPath::TYPath>("rootstock_path");
        // Keep "#id/@attr" intact when the master redirects at "#id".
        if (!rootstockPath || rootstockPath->empty()) {
            return;
        }

        auto unresolvedSuffix = attributes.Find<NYPath::TYPath>("unresolved_suffix");
        if (!unresolvedSuffix.has_value()) {
            return;
        }

        auto& header = *subrequest->RequestHeader;
        auto targetPath = *rootstockPath + *unresolvedSuffix;
        if (MaybeRewriteRequestTargetYPath(&header, targetPath)) {
            subrequest->RequestMessage = SetRequestHeader(
                subrequest->RequestMessage,
                header);
        }
    }

    // If resolve error occurred, patched response message and original resolve
    // error are returned. Otherwise, empty array and OK are returned.
    std::pair<TSharedRefArray, TError> WrapRetriableResolveError(
        int subrequestIndex,
        const TSharedRefArray& responseMessage)
    {
        auto* subrequest = &Subrequests_[subrequestIndex];
        if (!subrequest->IsResolved()) {
            // Subrequest wasn't resolved in Sequoia.
            return {};
        }

        auto header = ParseResponseHeader(subrequestIndex, responseMessage);
        if (!header.has_error()) {
            return {};
        }

        auto originalError = FromProto<TError>(header.error());

        auto wrappedError = NCypressProxy::WrapRetriableResolveError(originalError, subrequest->ResolvedNodeId);
        if (wrappedError.IsOK()) {
            return {};
        }

        ToProto(header.mutable_error(), wrappedError);

        return {CreateErrorResponseMessage(header), std::move(originalError)};
    }

    NRpc::NProto::TResponseHeader ParseResponseHeader(
        int subrequestIndex,
        const TSharedRefArray& responseMessage)
    {
        NRpc::NProto::TResponseHeader header;
        if (!TryParseResponseHeader(responseMessage, &header)) {
            auto error = TError(
                NRpc::EErrorCode::ProtocolError,
                "Error parsing response header")
                .With("request_id", RpcContext_->GetRequestId())
                .With("subrequest_index", subrequestIndex);
            YT_TLOG_WARNING("Error parsing response header")
                .With(error);

            THROW_ERROR error;
        }

        return header;
    }

    void ReplyOnSubrequests(TRange<int> subrequestIndices, TSharedRefArray responseMessage)
    {
        for (int index : subrequestIndices) {
            Subrequests_[index].Target = ERequestTarget::None;
            ReplyOnSubrequest(index, responseMessage);
        }
    }

    //! Rewrites subrequest header taking into account resolve result.
    /*!
     *  For Cypress resolve result we may want to rewrite target path in case of
     *  link resolution since it cannot be done without Sequoia tables.
     *
     *  For Sequoia resolve result we have to rewrite target path because right
     *  now method resolution in YTree relies on request header containing
     *  unresolved suffix as target path.
     */
    static void PatchRequestAfterResolve(
        TSubrequest* subrequest,
        const TMaybeUnreachableResolveResult& resolveResult,
        const std::vector<TResolvedPrerequisiteRevision>& resolvedPrerequisiteRevisions)
    {
        TStringBuf newPath;

        auto& header = *subrequest->RequestHeader;
        Visit(resolveResult,
            [&] (const TCypressResolveResult& cypressResolveResult) {
                newPath = cypressResolveResult.Path;
            },
            [&] (const TMasterResolveResult& /*masterResolveResult*/) {
                // NB: Path is currently unused in master requests.
            },
            [&] (const TSequoiaResolveResult& sequoiaResolveResult) {
                subrequest->ResolvedNodeId = sequoiaResolveResult.Id;
                NCypressClient::SetResolvedSequoiaObjectId(&header, subrequest->ResolvedNodeId);

                newPath = sequoiaResolveResult.UnresolvedSuffix;
            },
            [&] (const TUnreachableSequoiaResolveResult& unreachableResolveResult) {
                subrequest->ResolvedNodeId = unreachableResolveResult.Id;
                NCypressClient::SetResolvedSequoiaObjectId(&header, subrequest->ResolvedNodeId);

                newPath = "";
            });

        MaybeRewriteRequestTargetYPath(&header, newPath);

        // Otherwise there either were no prerequisite revisions,
        // or they were not parsed (because request will be forwarded to master).
        // In both scenarios no reason to patch prerequisite revisions.
        if (!resolvedPrerequisiteRevisions.empty()) {
            auto* prerequisitesExt = header.MutableExtension(NObjectClient::NProto::TPrerequisitesExt::prerequisites_ext);
            auto* revisions = prerequisitesExt->mutable_revisions();
            revisions->Clear();
            for (const auto& resolvedRevision : resolvedPrerequisiteRevisions) {
                auto* element = revisions->Add();
                ToProto(element->mutable_path(), resolvedRevision.NodePath);
                ToProto(element->mutable_resolved_node_id_hint(), resolvedRevision.NodeId);
                element->set_revision(ToProto(resolvedRevision.Revision));
            }
        }

        subrequest->RequestMessage = SetRequestHeader(
            subrequest->RequestMessage,
            header);
    }

    void RewriteRequestForForwardingToMaster(
        TSubrequest* subrequest,
        const TMaybeUnreachableResolveResult& resolveResult,
        const TForwardToMasterPayload& payload)
    {
        YT_ASSERT(subrequest->RequestHeader.has_value());

        auto& header = *subrequest->RequestHeader;
        const auto* cypressResolveResult = std::get_if<TCypressResolveResult>(&resolveResult);
        SetAllowResolveFromSequoiaObject(
            &header,
            subrequest->IsResolved() || (cypressResolveResult && cypressResolveResult->LookupSequoiaObjectById));
        if (payload.EffectiveAcl.has_value()) {
            SetSequoiaNodeEffectiveAcl(&header, *payload.EffectiveAcl);
        }
        SetSequoiaNodeHasRowLevelAce(&header, payload.HasRowLevelAce);

        auto* ypathExt = header.MutableExtension(NYTree::NProto::TYPathHeaderExt::ypath_header_ext);
        // Replace "<unresolved-suffix>"" with "#<object-id>/<unresolved-suffix>".
        if (const auto* sequoiaResolveResult = std::get_if<TSequoiaResolveResult>(&resolveResult)) {
            ypathExt->set_target_path(
                FromObjectId(sequoiaResolveResult->Id) + sequoiaResolveResult->UnresolvedSuffix);
        } else if (const auto* unreachableResolveResult = std::get_if<TUnreachableSequoiaResolveResult>(&resolveResult)) {
            ypathExt->set_target_path(FromObjectId(unreachableResolveResult->Id));
        }

        subrequest->RequestMessage = SetRequestHeader(subrequest->RequestMessage, header);

        YT_TLOG_DEBUG("Forwarding subrequest to master after resolve in Sequoia")
            .With("SubrequestIndex", subrequest->Index)
            .With("TargetPath", ypathExt->target_path());
    }

    //! Either executes subrequest in Sequoia or marks it as non-Sequoia. May
    //! alter subrequest message due to links resolution.
    std::optional<TSharedRefArray> ExecuteSequoiaSubrequest(TSubrequest* subrequest)
    {
        YT_VERIFY(
            subrequest->Target == ERequestTarget::Undetermined ||
            subrequest->Target == ERequestTarget::Sequoia);

        const auto& header = *subrequest->RequestHeader;

        auto originalTargetPath = ValidateAndMakeYPath(
            TRawYPath(GetRequestTargetYPath(header))
        );
        auto cypressTransactionId = GetTransactionId(header);
        auto prerequisiteTransactionIds = GetPrerequisiteTransactionIds(header);
        auto prerequisiteRevisions = GetPrerequisiteRevisions(header);

        auto error = CheckPrerequisiteRevisionsPaths(header, originalTargetPath, prerequisiteRevisions);
        if (!error.IsOK()) {
            return CreateErrorResponseMessage(error);
        }

        if (cypressTransactionId && !IsCypressTransactionType(TypeFromId(cypressTransactionId))) {
            // Requests with system transactions cannot be handled in Sequoia.
            subrequest->Target = ERequestTarget::Master;

            // Typical case is EndUpload. It can't be fully resolved because of
            // the lack of Cypress transaction.
            if (auto objectId = TryParseTargetObjectId(originalTargetPath)) {
                NCypressClient::SetResolvedSequoiaObjectId(&*subrequest->RequestHeader, objectId);
                subrequest->RequestMessage = SetRequestHeader(subrequest->RequestMessage, *subrequest->RequestHeader);
            }

            YT_TLOG_DEBUG("Forwarding subrequest to master because of non-Cypress transaction")
                .With("SubrequestIndex", subrequest->Index)
                .With("TransactionId", cypressTransactionId);

            return std::nullopt;
        }

        auto authenticationIdentity = TryGetAuthenticationIdentity(*subrequest->RequestHeader)
            .value_or(AuthenticationIdentity_);

        TSequoiaSessionPtr session;
        TMaybeUnreachableResolveResult resolveResult;
        try {
            TStringBuilder descriptionBuilder;
            descriptionBuilder.AppendFormat("%v %v", header.method(), originalTargetPath);
            const auto& ypathExt = header.GetExtension(NYTree::NProto::TYPathHeaderExt::ypath_header_ext);
            if (ypathExt.original_additional_paths_size() > 0) {
                descriptionBuilder.AppendFormat("; additional paths: %v", ypathExt.original_additional_paths());
            }

            session = TSequoiaSession::Start(
                Owner_->Bootstrap_,
                std::move(authenticationIdentity),
                descriptionBuilder.Flush(),
                cypressTransactionId,
                prerequisiteTransactionIds);
            // TODO(cherepashka): add resolve cache YT-25661.
            resolveResult = ResolvePathWithUnreachableResultAllowed(
                session,
                originalTargetPath,
                header.service(),
                header.method());
        } catch (const std::exception& ex) {
            YT_TLOG_DEBUG("Subrequest resolve failed")
                .With("SubrequestIndex", subrequest->Index)
                .With(ex);
            return CreateErrorResponseMessage(ex);
        }

        std::vector<TResolvedPrerequisiteRevision> resolvedPrerequisiteRevisions;
        // Otherwise request will be forwarded to master,
        // where prerequisite revisions will be validated before invocation.
        if (std::holds_alternative<TSequoiaResolveResult>(resolveResult)) {
            auto resolvedPrerequisiteRevisionsOrError = ResolvePrerequisiteRevisions(header, session, originalTargetPath, prerequisiteRevisions);
            if (!resolvedPrerequisiteRevisionsOrError.IsOK()) {
                return CreateErrorResponseMessage(resolvedPrerequisiteRevisionsOrError);
            }

            resolvedPrerequisiteRevisions = resolvedPrerequisiteRevisionsOrError.Value();
            AddValidatePrerequisiteRevisionsTransactionActions(resolvedPrerequisiteRevisions, session->SequoiaTransaction());
        }
        PatchRequestAfterResolve(subrequest, resolveResult, resolvedPrerequisiteRevisions);

        // NB: This can crash on invalid request header but it has been already
        // parsed before in order to predict if subrequest should be handled by
        // master.
        auto context = CreateSequoiaServiceContext(subrequest->RequestMessage);

        const auto& responseKeeper = Owner_->Bootstrap_->GetResponseKeeper();
        if (auto response = responseKeeper->FindResponse(context, session->SequoiaTransaction())) {
            session->Abort();
            return response;
        }

        NTracing::TChildTraceContextGuard traceContextGuard("SequoiaService.Invoke");

        auto invokeResult = CreateSequoiaService(Owner_->Bootstrap_)
            ->TryInvoke(context, session, resolveResult, resolvedPrerequisiteRevisions);
        return Visit(invokeResult,
            [&] (TRequestExecutedPayload) -> std::optional<TSharedRefArray> {
                auto error = CheckPrerequisitesAfterRequestInvocation(
                    header,
                    session,
                    Owner_->Bootstrap_->GetSequoiaClientCache()->Get(AuthenticationIdentity_),
                    originalTargetPath,
                    prerequisiteRevisions,
                    prerequisiteTransactionIds);
                if (!error.IsOK()) {
                    return CreateErrorResponseMessage(error);
                }
                return context->GetResponseMessage();
            },
            [&] (const TForwardToMasterPayload& payload) -> std::optional<TSharedRefArray> {
                RewriteRequestForForwardingToMaster(subrequest, resolveResult, payload);
                subrequest->Target = ERequestTarget::Master;
                return std::nullopt;
            });
    }

    void InvokeSequoiaRequests()
    {
        const auto& masterConnector = Owner_->Bootstrap_->GetMasterConnector();
        masterConnector->ValidateRegistration();

        bool hasSequoiaFallbackRequests = false;
        int relevantSubrequestCount = 0;
        auto isSubrequestRelevant = [] (const TSubrequest& subrequest) {
            return subrequest.Target == ERequestTarget::Undetermined ||
                subrequest.Target == ERequestTarget::Sequoia;
        };
        for (const auto& subrequest : Subrequests_) {
            if (isSubrequestRelevant(subrequest)) {
                ++relevantSubrequestCount;
            }
            if (subrequest.IsSequoiaFallback) {
                hasSequoiaFallbackRequests = true;
            }
        }

        if (relevantSubrequestCount == 0) {
            // No Sequoia requests are present.
            return;
        }

        MaybeSyncWithMaster(hasSequoiaFallbackRequests);

        const auto& invoker = Owner_->GetDefaultInvoker();
        std::vector<TFuture<std::optional<TSharedRefArray>>> asyncSubresponses;
        asyncSubresponses.reserve(relevantSubrequestCount);
        for (int subrequestIndex = 0; subrequestIndex < std::ssize(Subrequests_); ++subrequestIndex) {
            if (!isSubrequestRelevant(Subrequests_[subrequestIndex])) {
                continue;
            }

            auto future = BIND([subrequestIndex, this, this_ = MakeStrong(this)] {
                YT_TLOG_DEBUG("Executing subrequest in Sequoia")
                    .With("SubrequestIndex", subrequestIndex);
                auto& subrequest = Subrequests_[subrequestIndex];
                return ExecuteSequoiaSubrequest(&subrequest);
            })
                .AsyncVia(invoker)
                .Run();

            asyncSubresponses.push_back(std::move(future));
        }

        auto subresponses = WaitFor(AllSet(std::move(asyncSubresponses)))
            .ValueOrThrow();

        YT_VERIFY(std::ssize(subresponses) == relevantSubrequestCount);

        for (auto subrequestIndex = 0, subresponseIndex = 0; subrequestIndex < std::ssize(Subrequests_); ++subrequestIndex) {
            auto& subrequest = Subrequests_[subrequestIndex];

            if (!isSubrequestRelevant(subrequest)) {
                continue;
            }

            subrequest.Target = ERequestTarget::None;

            if (const auto& subresponseOrError = subresponses[subresponseIndex]; subresponseOrError.IsOK()) {
                if (auto& subresponse = subresponseOrError.Value()) {
                    ReplyOnSubrequest(subrequestIndex, *subresponse);
                }
            } else {
                YT_TLOG_DEBUG("Subrequest offloading failed")
                    .With("SubrequestIndex", subrequestIndex);
                ReplyOnSubrequest(subrequestIndex, subresponseOrError);
            }

            ++subresponseIndex;
        }
    }

    void Reply(const TError& error = {})
    {
        RpcContext_->Reply(error);
    }

    void MaybeWrapSubresponseRetriableError(TSharedRefArray* subresponseMessage)
    {
        NRpc::NProto::TResponseHeader subresponseHeader;
        if (!TryParseResponseHeader(*subresponseMessage, &subresponseHeader)) {
            YT_TLOG_ALERT("Failed to parse subresponse header");
            return;
        }

        if (!subresponseHeader.has_error()) {
            return;
        }

        auto error = FromProto<TError>(subresponseHeader.error());
        const auto* effectiveError = &error;
        if (error.GetCode() == NObjectClient::EErrorCode::ForwardedRequestFailed && !error.InnerErrors().empty()) {
            effectiveError = &error.InnerErrors().front();
        }

        if (NRpc::IsRetriableError(*effectiveError)) {
            YT_TLOG_DEBUG("Wrapping subresponse retriable error")
                .With("EffectiveError", *effectiveError);
            ToProto(subresponseHeader.mutable_error(),
                TError(NSequoiaClient::EErrorCode::SequoiaRetriableError, "Retriable Sequoia error")
                    .With(error));
            *subresponseMessage = SetResponseHeader(*subresponseMessage, subresponseHeader);
        }
    }

    void ReplyOnSubrequest(
        int subrequestIndex,
        TSharedRefArray subresponseMessage,
        NHydra::TRevision revision = NHydra::NullRevision)
    {
        // Caller is responsible for marking subrequest as executed.
        YT_VERIFY(Subrequests_[subrequestIndex].Target == ERequestTarget::None);

        MaybeWrapSubresponseRetriableError(&subresponseMessage);

        auto& response = RpcContext_->Response();

        auto* subresponse = response.add_subresponses();
        subresponse->set_index(subrequestIndex);
        subresponse->set_part_count(subresponseMessage.Size());
        if (revision != NHydra::NullRevision) {
            subresponse->set_revision(ToProto(revision));
        }

        response.Attachments().insert(
            response.Attachments().end(),
            subresponseMessage.Begin(),
            subresponseMessage.End());
    }

    void ReplyOnSubrequest(int subrequestIndex, const TError& error)
    {
        ReplyOnSubrequest(subrequestIndex, CreateErrorResponseMessage(error));
    }

    // Performs selective synchronization with
    // - the user directory,
    // - the ground update queues across all master cells.
    void MaybeSyncWithMaster(bool hasSequoiaFallbackRequests) const
    {
        const auto& userDirectorySynchronizer = Owner_->Bootstrap_->GetUserDirectorySynchronizer();
        WaitForFast(userDirectorySynchronizer->RecentSync())
            .ThrowOnError();

        const auto& config = Owner_->Bootstrap_->GetConfig()->Testing;
        if (!config->EnableUserDirectoryPerRequestSync &&
            !config->EnableGroundUpdateQueuesSync &&
            !hasSequoiaFallbackRequests)
        {
            return;
        }

        YT_TLOG_DEBUG("Synchronizing with master before Sequoia request invocation")
            .With("UserDirectoryPerRequestSync", config->EnableUserDirectoryPerRequestSync)
            .With("GroundUpdateQueuesSync", config->EnableGroundUpdateQueuesSync)
            .With("HasSequoiaFallbackRequests", hasSequoiaFallbackRequests);

        std::vector<TFuture<void>> futures;
        if (config->EnableUserDirectoryPerRequestSync) {
            futures.push_back(userDirectorySynchronizer->NextSync(true));
        }
        // TODO(aleksandra-zh): rename to ForceSync.
        if (config->EnableGroundUpdateQueuesSync || hasSequoiaFallbackRequests) {
            futures.push_back(DoSyncWithGroundUpdateQueues());
        }

        WaitFor(AllSucceeded(std::move(futures)))
            .ThrowOnError();

        YT_TLOG_DEBUG("Successfully synchronized with master");
    }

    TFuture<void> DoSyncWithGroundUpdateQueues() const
    {
        const auto& connection = Owner_->Bootstrap_->GetNativeConnection();
        const auto& masterCellDirectory = connection->GetMasterCellDirectory();
        auto cypressNodeHostCellTags = masterCellDirectory->GetMasterCellTagsWithRole(
            NCellMasterClient::EMasterCellRole::CypressNodeHost);
        auto sequoiaNodeHostCellTags = masterCellDirectory->GetMasterCellTagsWithRole(
            NCellMasterClient::EMasterCellRole::SequoiaNodeHost);
        // TODO(danilalexeev): Ensure sets are disjoint.
        auto cellTagsToSyncWith = std::ranges::join_view(
            std::array{
                cypressNodeHostCellTags | std::views::all,
                sequoiaNodeHostCellTags | std::views::all,
            });

        const auto& config = Owner_->Bootstrap_->GetConfig()->Testing;

        auto syncWithCell = [&] (TCellTag cellTag) {
            auto nonRetryingMasterChannel = masterCellDirectory->GetNonRetryingMasterChannelOrThrow(
                EMasterChannelKind::Leader,
                cellTag);
            auto proxy = TSequoiaTransactionServiceProxy(std::move(nonRetryingMasterChannel));
            proxy.SetDefaultTimeout(config->GroundUpdateQueuesSyncRequestTimeout);

            auto request = proxy.SyncWithGroundUpdateQueue();
            return request->Invoke().AsVoid();
        };

        std::vector<TFuture<void>> futures;
        for (auto cellTag : cellTagsToSyncWith) {
            futures.push_back(syncWithCell(cellTag));
        }
        return AllSucceeded(std::move(futures));
    }
};

////////////////////////////////////////////////////////////////////////////////

DEFINE_RPC_SERVICE_METHOD(TObjectService, Execute)
{
    auto cellTag = context->GetTargetMasterCellTag();
    auto masterChannelKind = context->GetTargetMasterChannelKind();

    context->AnnotateRequest()
        .With("RequestCount", request->part_counts_size());

    if (masterChannelKind != EMasterChannelKind::Leader &&
        masterChannelKind != EMasterChannelKind::Follower)
    {
        THROW_ERROR_EXCEPTION("Expected %Qlv or %Qlv master channel kind, got %Qlv",
            EMasterChannelKind::Leader,
            EMasterChannelKind::Follower,
            masterChannelKind);
    }

    auto session = New<TObjectService::TExecuteSession>(
        MakeStrong(this),
        context,
        cellTag,
        masterChannelKind);
    session->Run();
}

////////////////////////////////////////////////////////////////////////////////

DEFINE_RPC_SERVICE_METHOD(TObjectService, Mount)
{
    ExecuteTwoPhaseTableOperation(context, request, "Mounting");
}

DEFINE_RPC_SERVICE_METHOD(TObjectService, Unmount)
{
    ExecuteTwoPhaseTableOperation(context, request, "Unmounting");
}

DEFINE_RPC_SERVICE_METHOD(TObjectService, Remount)
{
    ExecuteTwoPhaseTableOperation(context, request, "Remounting");
}

DEFINE_RPC_SERVICE_METHOD(TObjectService, Freeze)
{
    ExecuteTwoPhaseTableOperation(context, request, "Freezing");
}

DEFINE_RPC_SERVICE_METHOD(TObjectService, Unfreeze)
{
    ExecuteTwoPhaseTableOperation(context, request, "Unfreezing");
}

DEFINE_RPC_SERVICE_METHOD(TObjectService, Reshard)
{
    ExecuteTwoPhaseTableOperation(context, request, "Resharding");
}

////////////////////////////////////////////////////////////////////////////////

DEFINE_RPC_SERVICE_METHOD(TObjectService, TwoPhaseAlter)
{
    ExecuteTwoPhaseTableOperation(context, request, "Altering");
}

////////////////////////////////////////////////////////////////////////////////

IObjectServicePtr CreateObjectService(IBootstrap* bootstrap)
{
    return New<TObjectService>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressProxy
