#include "object_manager.h"

#include "private.h"
#include "config.h"
#include "garbage_collector.h"
#include "master.h"
#include "master_type_handler.h"
#include "mutation_idempotizer.h"
#include "schema.h"
#include "type_handler.h"
#include "path_resolver.h"
#include "request_profiling_manager.h"
#include "helpers.h"

#include <yt/yt/server/master/cell_master/automaton.h>
#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/hydra_facade.h>
#include <yt/yt/server/master/cell_master/multicell_manager.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/server/master/chunk_server/chunk_list.h>
#include <yt/yt/server/master/chunk_server/medium_base.h>

#include <yt/yt/server/master/cypress_server/cypress_manager.h>
#include <yt/yt/server/master/cypress_server/node_detail.h>
#include <yt/yt/server/master/cypress_server/resolve_cache.h>

#include <yt/yt/server/master/object_server/proto/object_manager.pb.h>

#include <yt/yt/server/master/security_server/group.h>
#include <yt/yt/server/master/security_server/security_manager.h>
#include <yt/yt/server/master/security_server/user.h>
#include <yt/yt/server/master/security_server/account.h>

#include <yt/yt/server/master/sequoia_server/sequoia_manager.h>
#include <yt/yt/server/master/sequoia_server/revision.h>

#include <yt/yt/server/master/transaction_server/boomerang_tracker.h>
#include <yt/yt/server/master/transaction_server/transaction.h>
#include <yt/yt/server/master/transaction_server/transaction_manager.h>

#include <yt/yt/server/master/sequoia_server/config.h>

#include <yt/yt/server/lib/election/election_manager.h>

#include <yt/yt/server/lib/hive/hive_manager.h>

#include <yt/yt/server/lib/hydra/hydra_context.h>
#include <yt/yt/server/lib/hydra/entity_map.h>
#include <yt/yt/server/lib/hydra/mutation.h>
#include <yt/yt/server/lib/hydra/persistent_response_keeper.h>

#include <yt/yt/server/lib/misc/interned_attributes.h>

#include <yt/yt/server/lib/object_server/helpers.h>

#include <yt/yt/server/lib/transaction_server/helpers.h>

#include <yt/yt/ytlib/cypress_client/cypress_ypath_proxy.h>
#include <yt/yt/ytlib/cypress_client/rpc_helpers.h>

#include <yt/yt/ytlib/sequoia_client/client.h>
#include <yt/yt/ytlib/sequoia_client/transaction.h>

#include <yt/yt/ytlib/election/cell_manager.h>

#include <yt/yt/ytlib/object_client/master_ypath_proxy.h>
#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/ytlib/api/native/connection.h>
#include <yt/yt/ytlib/api/native/client.h>

#include <yt/yt/ytlib/hive/cell_directory.h>

#include <yt/yt/library/erasure/public.h>

#include <yt/yt/library/profiling/producer.h>

#include <yt/yt/core/profiling/timing.h>

#include <yt/yt/core/rpc/response_keeper.h>
#include <yt/yt/core/rpc/authentication_identity.h>

#include <yt/yt/core/ytree/node_detail.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

#include <yt/yt/core/ypath/tokenizer.h>

#include <yt/yt/core/misc/codicil.h>

#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/thread_affinity.h>

#include <library/cpp/yt/misc/range_formatters.h>
#include <library/cpp/yt/misc/variant.h>

namespace NYT::NObjectServer {

using namespace NBus;
using namespace NCellMaster;
using namespace NChunkServer;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NCypressServer;
using namespace NHiveServer;
using namespace NHydra;
using namespace NObjectClient;
using namespace NObjectClient;
using namespace NProfiling;
using namespace NRpc;
using namespace NSecurityServer;
using namespace NSequoiaClient;
using namespace NSequoiaServer;
using namespace NTransactionServer;
using namespace NTransactionSupervisor;
using namespace NYPath;
using namespace NYTree;
using namespace NYson;

using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = ObjectServerLogger;
static const IObjectTypeHandlerPtr NullTypeHandler;

////////////////////////////////////////////////////////////////////////////////

namespace {

TPathResolver::TResolveResult ResolvePath(
    NCellMaster::TBootstrap* bootstrap,
    const TYPath& path,
    const IServiceContextPtr& context)
{
    TPathResolver resolver(
        bootstrap,
        context->GetService(),
        context->GetMethod(),
        path,
        GetTransactionId(context));

    auto options = TPathResolverOptions{
        .InitialResolveDepth = GetResolveDepth(context->RequestHeader()),
        .AllowResolveFromSequoiaObject = GetAllowResolveFromSequoiaObject(context->RequestHeader()),
    };
    auto result = resolver.Resolve(options);
    if (result.CanCacheResolve) {
        options.PopulateResolveCache = true;
        auto populateResult = resolver.Resolve(options);
        YT_TLOG_DEBUG("Resolve cache populated")
            .With("Path", path)
            .With("UnresolvedPathSuffix", populateResult.UnresolvedPathSuffix)
            .With("Payload", populateResult.Payload);
    }
    return result;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

static TError ValidatePrerequisiteRevisionPaths(
    const NRpc::NProto::TRequestHeader& requestHeader,
    TObjectId targetObjectId,
    std::vector<TObjectId> additionalObjectIds,
    TObjectId prerequisiteObjectId)
{
    // Object at targetObjectId could be not created yet.
    if (targetObjectId && targetObjectId == prerequisiteObjectId) {
        return TError();
    }
    for (const auto& additionalObjectId : additionalObjectIds) {
        if (additionalObjectId == prerequisiteObjectId) {
            return TError();
        }
    }
    return TError(
        NObjectClient::EErrorCode::PrerequisitePathDifferFromExecutionPaths,
        "Requests with prerequisite paths different from target paths are prohibited in Cypress ")
        .With("prerequisite_object_id", prerequisiteObjectId)
        .With("target_path", GetOriginalRequestTargetYPath(requestHeader))
        .With("additional_paths", GetOriginalRequestAdditionalPaths(requestHeader));
}

////////////////////////////////////////////////////////////////////////////////

class TObjectManager
    : public IObjectManager
    , public NCellMaster::TMasterAutomatonPart
{
public:
    explicit TObjectManager(NCellMaster::TBootstrap* bootstrap);

    TObjectManager(
        TTestingTag,
        NCellMaster::TBootstrap* bootstrap);

    void Initialize() override;

    void RegisterHandler(IObjectTypeHandlerPtr handler) override;
    const IObjectTypeHandlerPtr& FindHandler(EObjectType type) const override;
    const IObjectTypeHandlerPtr& GetHandler(EObjectType type) const override;
    const IObjectTypeHandlerPtr& GetHandlerOrThrow(EObjectType type) const override;
    const IObjectTypeHandlerPtr& GetHandler(const TObject* object) const override;

    const std::set<EObjectType>& GetRegisteredTypes() const override;

    TObjectId GenerateId(EObjectType type, TObjectId hintId) override;

    int RefObject(TObject* object) override;
    int UnrefObject(TObject* object, int count = 1) override;
    int EphemeralRefObject(TObject* object) override;
    void EphemeralUnrefObject(TObject* object) override;
    void EphemeralUnrefObject(TObject* object, TEpoch epoch) override;
    int WeakRefObject(TObject* object) override;
    int WeakUnrefObject(TObject* object) override;

    TObject* FindObject(TObjectId id) override;
    TObject* GetObject(TObjectId id) override;
    TObject* GetObjectOrThrow(TObjectId id) override;
    TObject* GetWeakGhostObject(TObjectId id) override;
    void RemoveObject(TObject* object) override;

    std::optional<TObject*> FindObjectByAttributes(
        EObjectType type,
        const IAttributeDictionary* attributes) override;

    IYPathServicePtr CreateRemoteProxy(TObjectId id, int resolveDepth = 0) override;
    IYPathServicePtr CreateRemoteProxy(TCellTag cellTag) override;

    IObjectProxyPtr GetProxy(
        TObject* object,
        TTransaction* transaction = nullptr) override;

    void BranchAttributes(
        const TObject* originatingObject,
        TObject* branchedObject) override;
    void MergeAttributes(
        TObject* originatingObject,
        const TObject* branchedObject) override;
    void FillAttributes(
        TObject* object,
        const IAttributeDictionary& attributes) override;

    IYPathServicePtr GetRootService() override;

    TObject* GetMasterObject() override;
    IObjectProxyPtr GetMasterProxy() override;

    TObject* FindSchema(EObjectType type) override;
    TObject* GetSchema(EObjectType type) override;
    IObjectProxyPtr GetSchemaProxy(EObjectType type) override;

    std::unique_ptr<TMutation> CreateExecuteMutation(
        const IYPathServiceContextPtr& context,
        const TAuthenticationIdentity& identity) override;
    std::unique_ptr<TMutation> CreateDestroyObjectsMutation(
        const NProto::TReqDestroyObjects& request) override;

    TFuture<void> DestroyObjects(std::vector<TObjectId> objectIds) override;

    TFuture<void> GCCollect() override;

    TObject* CreateObject(
        TObjectId hintId,
        EObjectType type,
        IAttributeDictionary* attributes) override;

    TObject* ResolvePathToLocalObject(
        const TYPath& path,
        const std::optional<std::string>& service,
        const std::optional<std::string>& method,
        TTransaction* transaction,
        const TResolvePathOptions& options) override;

    TObject* ResolvePathToObject(
        const TYPath& path,
        const std::optional<std::string>& service,
        const std::optional<std::string>& method,
        TTransaction* transaction,
        const TResolvePathOptions& options) override;

    TObjectId ResolvePathToObjectId(
        const NYPath::TYPath& path,
        const std::optional<std::string>& service,
        const std::optional<std::string>& method,
        NTransactionServer::TTransaction* transaction,
        const TResolvePathOptions& options) override;

    TFuture<std::vector<TErrorOr<TVersionedObjectPath>>> ResolveObjectIdsToPaths(
        const std::vector<TVersionedObjectId>& objectIds) override;

    void ValidatePrerequisites(
        const NRpc::NProto::TRequestHeader& requestHeader,
        const std::string& service,
        const std::string& method,
        TObjectId targetObjectId,
        const std::vector<TObjectId>& additionalObjectIds,
        const NObjectClient::NProto::TPrerequisitesExt& prerequisites) override;

    TFuture<TSharedRefArray> ForwardObjectRequest(
        const TSharedRefArray& requestMessage,
        TCellTag cellTag,
        EPeerKind peerKind,
        bool* timeoutReserved) override;

    void ReplicateObjectCreationToSecondaryMaster(
        TObject* object,
        TCellTag cellTag) override;

    void ReplicateObjectAttributesToSecondaryMaster(
        TObject* object,
        TCellTag cellTag) override;

    NProfiling::TTimeCounter* GetMethodCumulativeExecuteTimeCounter(
        EObjectType type,
        const std::string& method) override;

    const TGarbageCollectorPtr& GetGarbageCollector() const override;

private:
    friend class TObjectProxyBase;

    class TRootService;
    using TRootServicePtr = TIntrusivePtr<TRootService>;

    class TRemoteProxy;

    const NProfiling::TBufferedProducerPtr BufferedProducer_ = New<NProfiling::TBufferedProducer>();

    struct TTypeEntry
    {
        IObjectTypeHandlerPtr Handler;
        TSchemaObject* SchemaObject = nullptr;
        IObjectProxyPtr SchemaProxy;
    };

    std::set<EObjectType> RegisteredTypes_;
    THashMap<EObjectType, TTypeEntry> TypeToEntry_;

    struct TMethodEntry
    {
        NProfiling::TTimeCounter CumulativeExecuteTimeCounter;
    };

    TSyncMap<std::pair<EObjectType, std::string>, std::unique_ptr<TMethodEntry>> MethodToEntry_;

    TRootServicePtr RootService_;

    TObjectId MasterObjectId_;
    std::unique_ptr<TMasterObject> MasterObject_;

    IObjectProxyPtr MasterProxy_;

    NConcurrency::TPeriodicExecutorPtr ProfilingExecutor_;

    TGarbageCollectorPtr GarbageCollector_;

    TMutationIdempotizerPtr MutationIdempotizer_;

    int CreatedObjects_ = 0;
    int DestroyedObjects_ = 0;

    //! Stores schemas (for serialization mostly).
    TEntityMap<TSchemaObject> SchemaMap_;

    // COMPAT(h0pless): RemoveListNodes.
    bool DropListNodeSchema_ = false;

    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);

    void SaveKeys(NCellMaster::TSaveContext& context) const;
    void SaveValues(NCellMaster::TSaveContext& context) const;

    void LoadKeys(NCellMaster::TLoadContext& context);
    void LoadValues(NCellMaster::TLoadContext& context);
    void OnAfterSnapshotLoaded() override;

    void OnRecoveryStarted() override;
    void OnRecoveryComplete() override;
    void SetZeroState() override;
    void Clear() override;
    void OnLeaderActive() override;
    void OnStopLeading() override;
    void OnStartFollowing() override;
    void OnStopFollowing() override;

    void CheckInvariants() override;

    void HydraExecuteLeader(
        const TAuthenticationIdentity& identity,
        const IYPathServiceContextPtr& rpcContext,
        TMutationContext* mutationContext);
    void HydraExecuteFollower(NProto::TReqExecute* request);
    void HydraDestroyObjects(NProto::TReqDestroyObjects* request);
    void HydraCreateForeignObject(NProto::TReqCreateForeignObject* request) noexcept;
    void HydraRemoveForeignObject(NProto::TReqRemoveForeignObject* request) noexcept;
    void HydraUnrefExportedObjects(NProto::TReqUnrefExportedObjects* request) noexcept;
    void HydraConfirmObjectLifeStage(NProto::TReqConfirmObjectLifeStage* request) noexcept;
    void HydraAdvanceObjectLifeStage(NProto::TReqAdvanceObjectLifeStage* request) noexcept;
    void HydraConfirmRemovalAwaitingCellsSyncObjects(NProto::TReqConfirmRemovalAwaitingCellsSyncObjects* request) noexcept;
    void HydraRemoveExpiredRecentlyAppliedMutationIds(NProto::TReqRemoveExpiredRecentlyAppliedMutationIds* request);
    void HydraPrepareDestroyObjects(
        TTransaction* transaction,
        NProto::TReqDestroyObjects* request,
        const TTransactionPrepareOptions& options);

    TFuture<void> DestroySequoiaObjects(std::unique_ptr<NProto::TReqDestroyObjects> request);

    void DoRemoveObject(TObject* object);
    void SendObjectLifeStageConfirmation(TObjectId objectId);
    void CheckRemovingObjectRefCounter(TObject* object);
    void CheckObjectLifeStageVoteCount(TObject* object);
    void ConfirmObjectLifeStageToNativeMasterCell(TObject* object);
    void AdvanceObjectLifeStageAtForeignMasterCells(TObject* object);

    void DoDestroyObjects(NProto::TReqDestroyObjects* request) noexcept;

    void OnProfiling();

    IAttributeDictionaryPtr GetReplicatedAttributes(
        TObject* object,
        bool mandatory,
        bool writableOnly);

    void DoReplicateObjectAttributesToSecondaryMaster(
        TObject* object,
        TCellTag cellTag,
        bool mandatory);

    void OnReplicateValuesToSecondaryMaster(TCellTag cellTag);

    const TDynamicObjectManagerConfigPtr& GetDynamicConfig();
    void OnDynamicConfigChanged(TDynamicClusterConfigPtr /*oldConfig*/);

    void InitSchemas();
    void ClearTypeToEntrySchemas();
};

////////////////////////////////////////////////////////////////////////////////

class TObjectManager::TRemoteProxy
    : public IYPathService
{
public:
    TRemoteProxy(TBootstrap* bootstrap, TObjectId objectId, int resolveDepth = 0)
        : Bootstrap_(bootstrap)
        , ObjectId_(objectId)
        , ForwardedCellTag_(CellTagFromId(ObjectId_))
        , ResolveDepth_(resolveDepth)
    { }

    TRemoteProxy(TBootstrap* bootstrap, TCellTag forwardedCellTag)
        : Bootstrap_(bootstrap)
        , ForwardedCellTag_(forwardedCellTag)
        , ResolveDepth_(0)
    { }

    TResolveResult Resolve(const TYPath& path, const IYPathServiceContextPtr& /*context*/) override
    {
        return TResolveResultHere{path};
    }

    void Invoke(const IYPathServiceContextPtr& context) override
    {
        try {
            GuardedInvoke(context);
        } catch (const std::exception& ex) {
            if (context->IsReplied()) {
                YT_TLOG_ALERT("Exception caught while forwarding remote request; request is already replied")
                    .With("RequestId", context->GetRequestId())
                    .With(ex);
            } else {
                context->Reply(ex);
            }
        }
    }

    void DoWriteAttributesFragment(
        IAsyncYsonConsumer* /*consumer*/,
        const TAttributeFilter& /*attributeFilter*/,
        bool /*stable*/) override
    {
        YT_TLOG_ALERT("TObjectManager::TRemoteProxy::DoWriteAttributesFragment called")
            .With("ObjectId", ObjectId_)
            .With("ForwardedCellTag", ForwardedCellTag_);

        THROW_ERROR_EXCEPTION("Unexpected error: TRemoteProxy::DoWriteAttributesFragment called, please report this")
            .With("object_id", ObjectId_)
            .With("forwarded_cell_tag", ForwardedCellTag_);
    }

    bool ShouldHideAttributes() override
    {
        return false;
    }

private:
    TBootstrap* const Bootstrap_;
    const TObjectId ObjectId_;
    const TCellTag ForwardedCellTag_;
    const int ResolveDepth_;

    void GuardedInvoke(const IYPathServiceContextPtr& context)
    {
        auto* mutationContext = TryGetCurrentMutationContext();
        if (mutationContext) {
            mutationContext->SetResponseKeeperSuppressed(true);
        }
        const auto& hydraManager  = Bootstrap_->GetHydraFacade()->GetHydraManager();
        bool isMutating = IsRequestMutating(context->RequestHeader());
        if (isMutating && hydraManager->GetAutomatonState() != EPeerState::Leading) {
            return;
        }

        const auto& requestPath = GetOriginalRequestTargetYPath(context->RequestHeader());
        context->AnnotateRequest()
            .WithFormat("Method", "%v.%v", context->GetService(), context->GetMethod())
            .With("Path", requestPath);

        const auto& responseKeeper = Bootstrap_->GetHydraFacade()->GetResponseKeeper();
        auto mutationId = mutationContext ? mutationContext->Request().MutationId : NullMutationId;

        auto requestMessage = context->GetRequestMessage();
        auto forwardedRequestHeader = context->RequestHeader();
        auto* forwardedYPathExt = forwardedRequestHeader.MutableExtension(NYTree::NProto::TYPathHeaderExt::ypath_header_ext);
        auto targetPathRewrite = ObjectId_
            ? MakeYPathRewrite(requestPath, ObjectId_, forwardedYPathExt->target_path())
            : MakeYPathRewrite(requestPath, requestPath);
        forwardedYPathExt->set_target_path(targetPathRewrite.Rewritten);

        std::vector<TObjectId> additionalObjectIds;
        TCompactVector<TYPathRewrite, TypicalAdditionalPathCount> additionalPathRewrites;
        for (int index = 0; index < forwardedYPathExt->additional_paths_size(); ++index) {
            const auto& additionalPath = forwardedYPathExt->additional_paths(index);
            auto additionalResolveResult = ResolvePath(Bootstrap_, additionalPath, context);
            const auto* additionalPayload = std::get_if<TPathResolver::TRemoteObjectRedirectPayload>(&additionalResolveResult.Payload);
            if (!additionalPayload || CellTagFromId(additionalPayload->ObjectId) != ForwardedCellTag_) {
                TError error(
                    NObjectClient::EErrorCode::CrossCellAdditionalPath,
                    "Request is cross-cell since it involves target path %v and additional path %v",
                    forwardedYPathExt->original_target_path(),
                    additionalPath);

                if (mutationId) {
                    // Make sure to end the request because we may be
                    // committing a boomerang mutation right now, and
                    // replies to those are passed via the response keeper.
                    if (auto setResponseKeeperPromise =
                        responseKeeper->EndRequest(mutationId, NRpc::CreateErrorResponseMessage(error), /*remember*/ false))
                    {
                        setResponseKeeperPromise();
                    }
                }

                THROW_ERROR(error);
            }
            auto additionalPathRewrite = MakeYPathRewrite(
                additionalPath,
                additionalPayload->ObjectId,
                additionalResolveResult.UnresolvedPathSuffix);
            forwardedYPathExt->set_additional_paths(index, additionalPathRewrite.Rewritten);
            additionalPathRewrites.push_back(std::move(additionalPathRewrite));

            if (Bootstrap_->GetDynamicConfig()->ObjectManager->ProhibitPrerequisiteRevisionsDifferFromExecutionPaths) {
                additionalObjectIds.push_back(additionalPayload->ObjectId);
            }
        }

        TCompactVector<TYPathRewrite, 4> prerequisiteRevisionPathRewrites;
        if (forwardedRequestHeader.HasExtension(NObjectClient::NProto::TPrerequisitesExt::prerequisites_ext)) {
            auto* prerequisitesExt = forwardedRequestHeader.MutableExtension(NObjectClient::NProto::TPrerequisitesExt::prerequisites_ext);
            for (int index = 0; index < prerequisitesExt->revisions_size(); ++index) {
                auto* prerequisite = prerequisitesExt->mutable_revisions(index);
                const auto& prerequisitePath = prerequisite->path();
                auto prerequisiteResolveResult = ResolvePath(Bootstrap_, prerequisitePath, context);
                const auto* prerequisitePayload = std::get_if<TPathResolver::TRemoteObjectRedirectPayload>(&prerequisiteResolveResult.Payload);
                if (!prerequisitePayload || CellTagFromId(prerequisitePayload->ObjectId) != ForwardedCellTag_) {
                    TError error(
                        NObjectClient::EErrorCode::CrossCellRevisionPrerequisitePath,
                        "Request is cross-cell since it involves target path %v and prerequisite revision path %v",
                        forwardedYPathExt->original_target_path(),
                        prerequisitePath);

                    if (mutationId) {
                        // Make sure to end the request because we may be
                        // committing a boomerang mutation right now, and
                        // replies to those are passed via the response keeper.
                        if (auto setResponseKeeperPromise =
                            responseKeeper->EndRequest(mutationId, NRpc::CreateErrorResponseMessage(error), false))
                        {
                            setResponseKeeperPromise();
                        }
                    }

                    THROW_ERROR(error);
                }

                if (Bootstrap_->GetDynamicConfig()->ObjectManager->ProhibitPrerequisiteRevisionsDifferFromExecutionPaths) {
                    ValidatePrerequisiteRevisionPaths(forwardedRequestHeader, ObjectId_, additionalObjectIds, prerequisitePayload->ObjectId)
                        .ThrowOnError();
                }

                auto prerequisitePathRewrite = MakeYPathRewrite(
                    prerequisitePath,
                    prerequisitePayload->ObjectId,
                    prerequisiteResolveResult.UnresolvedPathSuffix);
                prerequisite->set_path(prerequisitePathRewrite.Rewritten);
                prerequisiteRevisionPathRewrites.push_back(std::move(prerequisitePathRewrite));
            }
        }

        if (auto mutationId = GetMutationId(forwardedRequestHeader)) {
            SetMutationId(&forwardedRequestHeader, GenerateNextForwardedMutationId(mutationId), forwardedRequestHeader.retry());
        }

        if (ResolveDepth_ > 0) {
            SetResolveDepth(&forwardedRequestHeader, ResolveDepth_);
        }

        auto forwardedMessage = SetRequestHeader(requestMessage, forwardedRequestHeader);

        auto peerKind = isMutating ? EPeerKind::Leader : EPeerKind::Follower;
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        auto proxy = TObjectServiceProxy::FromDirectMasterChannel(
            multicellManager->GetMasterChannelOrThrow(ForwardedCellTag_, peerKind));
        // TODO(nadya02): Set the correct timeout here.
        proxy.SetDefaultTimeout(NRpc::HugeDoNotUseRpcRequestTimeout);

        auto batchReq = proxy.ExecuteBatchNoBackoffRetries();
        batchReq->SetOriginalRequestId(context->GetRequestId());
        const auto& config = Bootstrap_->GetConfig()->ObjectService;
        // Normally, forwarded request timeout is shortened so that backoff alarm on the remote side would trigger
        // earlier than locally. If the timeout is already too small, however, than, ideally, we should cancel
        // (local) backoff alarm. However, since such short timeouts are rare, and getting here requires non-warmed-up
        // resolve cache, and retrying a timed out request should help, and it's not trivial to cancel backoff alarm
        // from here, it's simpler to ignore this.
        batchReq->SetTimeout(
            ComputeForwardingTimeout(
                context->GetTimeout().value_or(config->DefaultExecuteTimeout),
                context->GetStartTime(),
                config->ForwardedRequestTimeoutReserve,
                /*reserved*/ nullptr));
        SetAuthenticationIdentity(batchReq, context->GetAuthenticationIdentity());
        batchReq->AddRequestMessage(std::move(forwardedMessage));

        auto forwardedRequestId = batchReq->GetRequestId();

        const auto& requestProfilingManager = Bootstrap_->GetRequestProfilingManager();
        auto counters = requestProfilingManager->GetCounters(context->GetAuthenticationIdentity().UserTag, context->GetMethod());
        counters->AutomatonForwardingRequestCounter.Increment();

        YT_TLOG_DEBUG("Forwarding object request")
            .WithFormat("RequestId", "%v -> %v", context->GetRequestId(), forwardedRequestId)
            .With("Service", context->GetService())
            .With("Method", context->GetMethod())
            .With("TargetPath", targetPathRewrite)
            .WithIf(!additionalPathRewrites.empty(), "AdditionalPaths", additionalPathRewrites)
            .WithIf(!prerequisiteRevisionPathRewrites.empty(), "PrerequisiteRevisionPaths", prerequisiteRevisionPathRewrites)
            .With("AuthenticationIdentity", context->GetAuthenticationIdentity())
            .With("Mutating", isMutating)
            .With("CellTag", ForwardedCellTag_)
            .With("PeerKind", peerKind);

        batchReq->Invoke().Subscribe(
            BIND([
                context,
                forwardedRequestId,
                bootstrap = Bootstrap_,
                mutationId
            ] (const TObjectServiceProxy::TErrorOrRspExecuteBatchPtr& batchRspOrError) {
                const auto& responseKeeper = bootstrap->GetHydraFacade()->GetResponseKeeper();

                if (!batchRspOrError.IsOK()) {
                    YT_TLOG_DEBUG("Forwarded request failed")
                        .WithFormat("RequestId", "%v -> %v", context->GetRequestId(), forwardedRequestId)
                        .With(batchRspOrError);
                    auto error = TError(NObjectClient::EErrorCode::ForwardedRequestFailed, "Forwarded request failed")
                        .With(batchRspOrError);
                    context->Reply(error);
                    if (mutationId) {
                        if (auto setResponseKeeperPromise = responseKeeper->EndRequest(mutationId, error, false)) {
                            setResponseKeeperPromise();
                        }
                    }
                    return;
                }

                YT_TLOG_DEBUG("Forwarded request succeeded")
                    .WithFormat("RequestId", "%v -> %v", context->GetRequestId(), forwardedRequestId);

                const auto& batchRsp = batchRspOrError.Value();
                const auto& responseMessage = batchRsp->GetResponseMessage(0);

                context->Reply(responseMessage);
                if (mutationId) {
                    if (auto setResponseKeeperPromise = responseKeeper->EndRequest(mutationId, responseMessage, false)) {
                        setResponseKeeperPromise();
                    }
                }
            }).Via(Bootstrap_->GetHydraFacade()->GetGuardedAutomatonInvoker(EAutomatonThreadQueue::ObjectService)));
    }
};

////////////////////////////////////////////////////////////////////////////////

class TObjectManager::TRootService
    : public IYPathService
{
public:
    explicit TRootService(TBootstrap* bootstrap)
        : Bootstrap_(bootstrap)
    { }

    TResolveResult Resolve(const TYPath& path, const IYPathServiceContextPtr& context) override
    {
        if (IsRequestMutating(context->RequestHeader()) && !HasHydraContext()) {
            // Nested call or recovery.
            return TResolveResultHere{path};
        } else {
            return DoResolveThere(path, context);
        }
    }

    void Invoke(const IYPathServiceContextPtr& context) override
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto mutation = objectManager->CreateExecuteMutation(context, context->GetAuthenticationIdentity());
        mutation->SetAllowLeaderForwarding(true);
        mutation->SetCurrentTraceContext();
        mutation->Commit()
            .Subscribe(BIND([=] (const TErrorOr<TMutationResponse>& resultOrError) {
                if (!resultOrError.IsOK()) {
                    // Reply with commit error.
                    context->Reply(resultOrError);
                    return;
                }
                const auto& result = resultOrError.Value();
                if (result.Origin != EMutationResponseOrigin::Commit) {
                    // Reply with explicit response.
                    context->Reply(result.Data);
                    return;
                }
            }));
    }

    void DoWriteAttributesFragment(
        IAsyncYsonConsumer* /*consumer*/,
        const TAttributeFilter& /*attributeFilter*/,
        bool /*stable*/) override
    {
        YT_ABORT();
    }

    bool ShouldHideAttributes() override
    {
        YT_ABORT();
    }

private:
    TBootstrap* const Bootstrap_;


    TResolveResult DoResolveThere(const TYPath& targetPath, const IYPathServiceContextPtr& context)
    {
        auto resolvePath = ResolvePath(Bootstrap_, targetPath, context);
        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto proxy = Visit(resolvePath.Payload,
            [&] (const TPathResolver::TLocalObjectPayload& targetPayload) -> IYPathServicePtr {
                // Looks like a necessary evil  :(
                // COMPAT(kvk1920): remove when similar backup-related compat
                // will be removed from path resolver. Moreover, see comment in
                // yt/yt/core/ytree/ypath_client.cpp in ExecuteVerb().
                // There is no version from which this compat may be removed but
                // there are some conditions:
                //   - backup sessions don't try to figure out externalized tx
                //     ID by themselves;
                //   - all native clients were updated EVERYWHERE (because
                //     backup session may be cross-cluster).
                if (context) {
                    auto originalTransactionId = GetTransactionId(context->RequestHeader());
                    auto effectiveTransactionId = GetObjectId(targetPayload.Transaction);
                    if (originalTransactionId != effectiveTransactionId) {
                        auto patchedRequestHeader = std::make_unique<NRpc::NProto::TRequestHeader>();
                        patchedRequestHeader->CopyFrom(context->GetRequestHeader());
                        SetTransactionId(patchedRequestHeader.get(), targetPayload.Transaction->GetId());
                        context->SetRequestHeader(std::move(patchedRequestHeader));
                        YT_TLOG_DEBUG("Request transaction compat applied")
                            .With("OriginalTransactionId", originalTransactionId)
                            .With("EffectiveTransactionId", effectiveTransactionId);
                    }
                }

                return objectManager->GetProxy(targetPayload.Object, targetPayload.Transaction);
            },
            [&] (const TPathResolver::TRemoteObjectRedirectPayload& payload) -> IYPathServicePtr  {
                return objectManager->CreateRemoteProxy(payload.ObjectId, payload.ResolveDepth);
            },
            [&] (const TPathResolver::TMissingObjectPayload& /*payload*/) -> IYPathServicePtr {
                return TNonexistingService::Get();
            },
            [&] (const TPathResolver::TSequoiaRedirectPayload& payload) -> IYPathServicePtr {
                THROW_ERROR_EXCEPTION(NObjectClient::EErrorCode::RequestInvolvesSequoia,
                    "Request involves Sequoia shard")
                    .With("path", targetPath)
                    .With("unresolved_suffix", resolvePath.UnresolvedPathSuffix)
                    .With("rootstock_node_id", payload.RootstockNodeId)
                    .With("rootstock_path", payload.RootstockPath);
            });

        return TResolveResultThere{
            std::move(proxy),
            std::move(resolvePath.UnresolvedPathSuffix)
        };
    }
};

////////////////////////////////////////////////////////////////////////////////

TObjectManager::TObjectManager(TBootstrap* bootstrap)
    : TMasterAutomatonPart(bootstrap, NCellMaster::EAutomatonThreadQueue::ObjectManager)
    , RootService_(New<TRootService>(Bootstrap_))
    , GarbageCollector_(New<TGarbageCollector>(Bootstrap_))
    , MutationIdempotizer_(New<TMutationIdempotizer>(Bootstrap_))
{
    ObjectServerProfiler()
        .WithDefaultDisabled()
        .AddProducer("", BufferedProducer_);

    YT_VERIFY(bootstrap);

    RegisterLoader(
        "ObjectManager.Keys",
        BIND_NO_PROPAGATE(&TObjectManager::LoadKeys, Unretained(this)));
    RegisterLoader(
        "ObjectManager.Values",
        BIND_NO_PROPAGATE(&TObjectManager::LoadValues, Unretained(this)));

    RegisterSaver(
        ESyncSerializationPriority::Keys,
        "ObjectManager.Keys",
        BIND_NO_PROPAGATE(&TObjectManager::SaveKeys, Unretained(this)));
    RegisterSaver(
        ESyncSerializationPriority::Values,
        "ObjectManager.Values",
        BIND_NO_PROPAGATE(&TObjectManager::SaveValues, Unretained(this)));

    RegisterHandler(CreateMasterTypeHandler(Bootstrap_));

    RegisterMethod(BIND_NO_PROPAGATE(&TObjectManager::HydraExecuteFollower, Unretained(this)));
    RegisterMethod(BIND_NO_PROPAGATE(&TObjectManager::HydraDestroyObjects, Unretained(this)));
    RegisterMethod(BIND_NO_PROPAGATE(&TObjectManager::HydraCreateForeignObject, Unretained(this)));
    RegisterMethod(BIND_NO_PROPAGATE(&TObjectManager::HydraRemoveForeignObject, Unretained(this)));
    RegisterMethod(BIND_NO_PROPAGATE(&TObjectManager::HydraUnrefExportedObjects, Unretained(this)));
    RegisterMethod(BIND_NO_PROPAGATE(&TObjectManager::HydraConfirmObjectLifeStage, Unretained(this)));
    RegisterMethod(BIND_NO_PROPAGATE(&TObjectManager::HydraAdvanceObjectLifeStage, Unretained(this)));
    RegisterMethod(BIND_NO_PROPAGATE(&TObjectManager::HydraConfirmRemovalAwaitingCellsSyncObjects, Unretained(this)));
    RegisterMethod(BIND_NO_PROPAGATE(&TObjectManager::HydraRemoveExpiredRecentlyAppliedMutationIds, Unretained(this)));

    auto primaryCellTag = Bootstrap_->GetMulticellManager()->GetPrimaryCellTag();
    MasterObjectId_ = MakeWellKnownId(EObjectType::Master, primaryCellTag);
}

TObjectManager::TObjectManager(TTestingTag tag, TBootstrap* bootstrap)
    : TMasterAutomatonPart(tag, bootstrap)
    , RootService_(New<TRootService>(Bootstrap_))
    , GarbageCollector_(New<TGarbageCollector>(Bootstrap_))
{ }

void TObjectManager::Initialize()
{
    const auto& configManager = Bootstrap_->GetConfigManager();
    configManager->SubscribeConfigChanged(BIND_NO_PROPAGATE(&TObjectManager::OnDynamicConfigChanged, MakeWeak(this)));

    const auto& transactionManager = Bootstrap_->GetTransactionManager();
    transactionManager->RegisterTransactionActionHandlers<NProto::TReqDestroyObjects>({
        .Prepare = BIND_NO_PROPAGATE(&TObjectManager::HydraPrepareDestroyObjects, Unretained(this)),
    });

    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    if (multicellManager->IsPrimaryMaster()) {
        multicellManager->SubscribeReplicateValuesToSecondaryMaster(
            BIND_NO_PROPAGATE(&TObjectManager::OnReplicateValuesToSecondaryMaster, MakeWeak(this)));
    }

    ProfilingExecutor_ = New<TPeriodicExecutor>(
        Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(EAutomatonThreadQueue::Periodic),
        BIND(&TObjectManager::OnProfiling, MakeWeak(this)),
        TDynamicObjectManagerConfig::DefaultProfilingPeriod);
    ProfilingExecutor_->Start();
}

IYPathServicePtr TObjectManager::GetRootService()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return RootService_;
}

TObject* TObjectManager::GetMasterObject()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return MasterObject_.get();
}

IObjectProxyPtr TObjectManager::GetMasterProxy()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return MasterProxy_;
}

TObject* TObjectManager::FindSchema(EObjectType type)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto it = TypeToEntry_.find(type);
    return it == TypeToEntry_.end() ? nullptr : it->second.SchemaObject;
}

TObject* TObjectManager::GetSchema(EObjectType type)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto* schema = FindSchema(type);
    YT_VERIFY(schema);
    return schema;
}

IObjectProxyPtr TObjectManager::GetSchemaProxy(EObjectType type)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    const auto& entry = GetOrCrash(TypeToEntry_, type);
    YT_VERIFY(entry.SchemaProxy);
    return entry.SchemaProxy;
}

void TObjectManager::RegisterHandler(IObjectTypeHandlerPtr handler)
{
    // No thread affinity check here.
    // This will be called during init-time only but from an unspecified thread.
    YT_VERIFY(handler);

    TTypeEntry entry;
    entry.Handler = std::move(handler);
    auto type = entry.Handler->GetType();
    EmplaceOrCrash(TypeToEntry_, type, entry);
    EmplaceOrCrash(RegisteredTypes_, type);

    auto flags = entry.Handler->GetFlags();
    YT_TLOG_ALERT_IF(
        Any(flags & ETypeFlags::TwoPhaseCreation) && !Any(flags & ETypeFlags::ReplicateCreate),
        "Two-phase creation is enabled for an object type that has creation replication disabled")
        .With("ObjectType", type);
    YT_TLOG_ALERT_IF(
        Any(flags & ETypeFlags::TwoPhaseRemoval) && !Any(flags & ETypeFlags::ReplicateDestroy),
        "Two-phase removal is enabled for an object that has destruction replication disabled")
        .With("ObjectType", type);

    if (HasSchema(type)) {
        auto schemaType = SchemaTypeFromType(type);
        TypeToEntry_[schemaType].Handler = CreateSchemaTypeHandler(Bootstrap_, type);

        auto primaryCellTag = Bootstrap_->GetMulticellManager()->GetPrimaryCellTag();
        auto schemaObjectId = MakeSchemaObjectId(type, primaryCellTag);

        YT_TLOG_INFO("Type registered")
            .With("Type", type)
            .With("SchemaObjectId", schemaObjectId);
    } else {
        YT_TLOG_INFO("Type registered")
            .With("Type", type);
    }
}

const IObjectTypeHandlerPtr& TObjectManager::FindHandler(EObjectType type) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto it = TypeToEntry_.find(type);
    return it == TypeToEntry_.end() ? NullTypeHandler : it->second.Handler;
}

const IObjectTypeHandlerPtr& TObjectManager::GetHandler(EObjectType type) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    const auto& handler = FindHandler(type);
    YT_VERIFY(handler);

    return handler;
}

const IObjectTypeHandlerPtr& TObjectManager::GetHandlerOrThrow(EObjectType type) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    const auto& handler = FindHandler(type);
    if (!handler) {
        THROW_ERROR_EXCEPTION("Unknown object type %Qlv",
            type);
    }

    return handler;
}

const IObjectTypeHandlerPtr& TObjectManager::GetHandler(const TObject* object) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();
    return GetHandler(object->GetType());
}

const std::set<EObjectType>& TObjectManager::GetRegisteredTypes() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return RegisteredTypes_;
}

TObjectId TObjectManager::GenerateId(EObjectType type, TObjectId hintId)
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    ++CreatedObjects_;

    if (hintId) {
        YT_TLOG_ALERT_UNLESS(type == TypeFromId(hintId), "Provided object id does not match the provided type")
            .With("Type", type)
            .With("TypeFromId", TypeFromId(hintId))
            .With("Id", hintId);

        return hintId;
    }

    auto* hydraContext = GetCurrentHydraContext();
    auto version = hydraContext->GetVersion();
    auto entropy = hydraContext->RandomGenerator()->Generate<ui32>();

    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    auto cellTag = multicellManager->GetCellTag();

    // NB: The highest 16 bits of hash are used for externalizing cell tag in
    // externalized transaction ids.
    // NB: System transactions are not externalizeable.
    if (type == EObjectType::Transaction || type == EObjectType::NestedTransaction) {
        entropy &= 0xffff;
    }

    auto result = MakeRegularId(type, cellTag, version, entropy);

    if (auto* mutationContext = TryGetCurrentMutationContext()) {
        mutationContext->CombineStateHash(result);
    }

    return result;
}

int TObjectManager::RefObject(TObject* object)
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
    YT_ASSERT(!object->IsGhost());
    YT_ASSERT(object->IsTrunk());

    int refCounter = object->RefObject();
    YT_TLOG_DEBUG("Object referenced")
        .With("Id", object->GetId())
        .With("RefCounter", refCounter)
        .With("EphemeralRefCounter", object->GetObjectEphemeralRefCounter())
        .With("WeakRefCounter", object->GetObjectWeakRefCounter());

    if (object->GetLifeStage() >= EObjectLifeStage::RemovalPreCommitted) {
        YT_TLOG_ALERT("Object referenced after its removal has been pre-committed")
            .With("ObjectId", object->GetId())
            .With("LifeStage", object->GetLifeStage());
    }

    if (refCounter == 1) {
        GarbageCollector_->UnregisterZombie(object);
    }

    return refCounter;
}

int TObjectManager::UnrefObject(TObject* object, int count)
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
    YT_ASSERT(IsObjectAlive(object));
    YT_ASSERT(object->IsTrunk());

    int refCounter = object->UnrefObject(count);
    YT_TLOG_DEBUG("Object unreferenced")
        .With("Id", object->GetId())
        .With("RefCounter", refCounter)
        .With("EphemeralRefCounter", object->GetObjectEphemeralRefCounter())
        .With("WeakRefCounter", object->GetObjectWeakRefCounter());

    if (refCounter == 0) {
        const auto& handler = GetHandler(object);
        handler->ZombifyObject(object);

        GarbageCollector_->RegisterZombie(object);

        auto flags = handler->GetFlags();
        if (object->IsNative() &&
            Any(flags & ETypeFlags::ReplicateDestroy) &&
            None(flags & ETypeFlags::TwoPhaseRemoval))
        {
            NProto::TReqRemoveForeignObject request;
            ToProto(request.mutable_object_id(), object->GetId());

            const auto& multicellManager = Bootstrap_->GetMulticellManager();
            auto replicationCellTags = handler->GetReplicationCellTags(object);
            multicellManager->PostToMasters(request, replicationCellTags);
        }
    }

    if (object->GetLifeStage() == EObjectLifeStage::RemovalStarted) {
        CheckRemovingObjectRefCounter(object);
    }

    return refCounter;
}

int TObjectManager::EphemeralRefObject(TObject* object)
{
    return GarbageCollector_->EphemeralRefObject(object);
}

void TObjectManager::EphemeralUnrefObject(TObject* object)
{
    return GarbageCollector_->EphemeralUnrefObject(object);
}

void TObjectManager::EphemeralUnrefObject(TObject* object, TEpoch epoch)
{
    GarbageCollector_->EphemeralUnrefObject(object, epoch);
}

int TObjectManager::WeakRefObject(TObject* object)
{
    return GarbageCollector_->WeakRefObject(object);
}

int TObjectManager::WeakUnrefObject(TObject* object)
{
    return GarbageCollector_->WeakUnrefObject(object);
}

void TObjectManager::SaveKeys(NCellMaster::TSaveContext& context) const
{
    SchemaMap_.SaveKeys(context);
    GarbageCollector_->SaveKeys(context);
    MutationIdempotizer_->Save(context);
}

void TObjectManager::SaveValues(NCellMaster::TSaveContext& context) const
{
    SchemaMap_.SaveValues(context);
    GarbageCollector_->SaveValues(context);
}

void TObjectManager::LoadKeys(NCellMaster::TLoadContext& context)
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    SchemaMap_.LoadKeys(context);
    GarbageCollector_->LoadKeys(context);
    MutationIdempotizer_->Load(context);
}

void TObjectManager::LoadValues(NCellMaster::TLoadContext& context)
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    SchemaMap_.LoadValues(context);

    InitSchemas();

    GarbageCollector_->LoadValues(context);

    DropListNodeSchema_ = context.GetVersion() < EMasterReign::RemoveListNodes;
}

void TObjectManager::OnAfterSnapshotLoaded()
{
    GarbageCollector_->OnAfterSnapshotLoaded();

    auto dropSchema = [&] (EObjectType schemaType) {
        auto primaryCellTag = Bootstrap_->GetMulticellManager()->GetPrimaryCellTag();
        auto schemaId = MakeSchemaObjectId(schemaType, primaryCellTag);
        if (auto* schema = SchemaMap_.Find(schemaId)) {
            auto& acd = schema->Acd();
            acd.SetOwner(nullptr);
            acd.ClearEntries();
            SchemaMap_.Remove(schemaId);

            auto refCounter = schema->GetObjectRefCounter(/*flushUnrefs*/ true);
            if (refCounter != 1) {
                YT_TLOG_ALERT("List node schema object is in use")
                    .With("RefCounter", refCounter);
            }

            schema->SetLifeStage(EObjectLifeStage::RemovalCommitted);
        }
    };

    if (DropListNodeSchema_) {
        dropSchema(EObjectType::DeprecatedListNode);
    }
}

void TObjectManager::SetZeroState()
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    TMasterAutomatonPart::SetZeroState();

    InitSchemas();
}

void TObjectManager::Clear()
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    TMasterAutomatonPart::Clear();

    MasterObject_ = TPoolAllocator::New<TMasterObject>(MasterObjectId_);
    MasterObject_->RefObject();

    MasterProxy_ = GetHandler(EObjectType::Master)->GetProxy(MasterObject_.get(), nullptr);

    ClearTypeToEntrySchemas();
    SchemaMap_.Clear();

    CreatedObjects_ = 0;
    DestroyedObjects_ = 0;

    DropListNodeSchema_ = false;

    GarbageCollector_->Clear();
    MutationIdempotizer_->Clear();
}

void TObjectManager::ClearTypeToEntrySchemas()
{
    for (auto& [_, entry] : TypeToEntry_) {
        entry.SchemaObject = nullptr;
        entry.SchemaProxy.Reset();
    }
}

void TObjectManager::InitSchemas()
{
    auto primaryCellTag = Bootstrap_->GetMulticellManager()->GetPrimaryCellTag();
    for (auto type : RegisteredTypes_) {
        if (!HasSchema(type)) {
            continue;
        }

        auto id = MakeSchemaObjectId(type, primaryCellTag);
        if (!SchemaMap_.Contains(id)) {
            auto schemaObject = TPoolAllocator::New<TSchemaObject>(id);
            schemaObject->RefObject();
            SchemaMap_.Insert(id, std::move(schemaObject));
        }

        auto& entry = TypeToEntry_[type];
        entry.SchemaObject = SchemaMap_.Get(id);
        entry.SchemaProxy = GetProxy(entry.SchemaObject);
    }
}

void TObjectManager::OnRecoveryStarted()
{
    TMasterAutomatonPart::OnRecoveryStarted();

    BufferedProducer_->SetEnabled(false);

    GarbageCollector_->Reset();
}

void TObjectManager::OnRecoveryComplete()
{
    TMasterAutomatonPart::OnRecoveryComplete();

    BufferedProducer_->SetEnabled(true);
}

void TObjectManager::OnLeaderActive()
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    TMasterAutomatonPart::OnLeaderActive();

    GarbageCollector_->Start();
    MutationIdempotizer_->Start();
}

void TObjectManager::OnStopLeading()
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    TMasterAutomatonPart::OnStopLeading();

    GarbageCollector_->Stop();
    MutationIdempotizer_->Stop();
}

void TObjectManager::OnStartFollowing()
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    TMasterAutomatonPart::OnStartFollowing();

    GarbageCollector_->Start();
}

void TObjectManager::OnStopFollowing()
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    TMasterAutomatonPart::OnStopFollowing();

    GarbageCollector_->Stop();
}

void TObjectManager::CheckInvariants()
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    TMasterAutomatonPart::CheckInvariants();

    for (const auto& [type, entry] : TypeToEntry_) {
        const auto& typeHandler = entry.Handler;
        typeHandler->CheckInvariants(Bootstrap_);
    }
}

TObject* TObjectManager::FindObject(TObjectId id)
{
    VerifyPersistentStateRead();

    const auto& handler = FindHandler(TypeFromId(id));
    if (!handler) {
        return nullptr;
    }

    return handler->FindObject(id);
}

TObject* TObjectManager::GetObject(TObjectId id)
{
    VerifyPersistentStateRead();

    auto* object = FindObject(id);
    YT_VERIFY(object);
    return object;
}

TObject* TObjectManager::GetObjectOrThrow(TObjectId id)
{
    VerifyPersistentStateRead();

    auto* object = FindObject(id);
    if (!IsObjectAlive(object)) {
        THROW_ERROR_EXCEPTION(
            NYTree::EErrorCode::ResolveError,
            "No such object %v",
            id)
            .With("missing_object_id", id);
    }

    return object;
}

TObject* TObjectManager::GetWeakGhostObject(TObjectId id)
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
    return GarbageCollector_->GetWeakGhostObject(id);
}

void TObjectManager::RemoveObject(TObject* object)
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    if (object->GetLifeStage() != EObjectLifeStage::CreationCommitted) {
        THROW_ERROR_EXCEPTION("Object life stage is %Qlv",
            object->GetLifeStage())
            .With("object_id", object->GetId());
    }

    const auto& handler = GetHandler(object);
    auto flags = handler->GetFlags();
    if (None(flags & ETypeFlags::Removable)) {
        THROW_ERROR_EXCEPTION("Object cannot be removed");
    }

    if (object->IsForeign()) {
        THROW_ERROR_EXCEPTION("Object is foreign");
    }

    auto objectRefCounter = object->GetObjectRefCounter(/*flushUnrefs*/ true);

    if (object->IsNative() &&
        Any(flags & ETypeFlags::TwoPhaseRemoval))
    {
        YT_TLOG_DEBUG("Two-phase object removal started")
            .With("ObjectId", object->GetId())
            .With("RefCounter", objectRefCounter);

        object->SetLifeStage(EObjectLifeStage::RemovalStarted);
        object->ResetLifeStageVoteCount();

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        NProto::TReqRemoveForeignObject request;
        ToProto(request.mutable_object_id(), object->GetId());
        multicellManager->PostToMasters(request, handler->GetReplicationCellTags(object));

        CheckRemovingObjectRefCounter(object);
    } else {
        if (objectRefCounter != 1) {
            THROW_ERROR_EXCEPTION("Object is in use");
        }

        object->SetLifeStage(EObjectLifeStage::RemovalCommitted);
        DoRemoveObject(object);
    }
}

IYPathServicePtr TObjectManager::CreateRemoteProxy(TObjectId id, int resolveDepth)
{
    return New<TRemoteProxy>(Bootstrap_, id, resolveDepth);
}

IYPathServicePtr TObjectManager::CreateRemoteProxy(TCellTag cellTag)
{
    return New<TRemoteProxy>(Bootstrap_, cellTag);
}

IObjectProxyPtr TObjectManager::GetProxy(
    TObject* object,
    TTransaction* transaction)
{
    VerifyPersistentStateRead();

    YT_VERIFY(IsObjectAlive(object));

    // Fast path.
    if (object == MasterObject_.get()) {
        return MasterProxy_;
    }

    // Slow path.
    const auto& handler = FindHandler(object->GetType());
    if (!handler) {
        return nullptr;
    }

    return handler->GetProxy(object, transaction);
}

void TObjectManager::BranchAttributes(
    const TObject* /*originatingObject*/,
    TObject* /*branchedObject*/)
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
    // We don't store empty deltas at the moment
}

void TObjectManager::MergeAttributes(
    TObject* originatingObject,
    const TObject* branchedObject)
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    const auto* branchedAttributes = branchedObject->GetAttributes();
    if (!branchedAttributes)
        return;

    auto* originatingAttributes = originatingObject->GetMutableAttributes();
    for (const auto& [key, value] : branchedAttributes->Attributes()) {
        if (!value && originatingObject->IsTrunk()) {
            originatingAttributes->TryRemove(key);
        } else {
            originatingAttributes->Set(key, value);
        }
    }

    if (originatingAttributes->Attributes().empty()) {
        originatingObject->ClearAttributes();
    }
}

void TObjectManager::FillAttributes(
    TObject* object,
    const IAttributeDictionary& attributes)
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    auto pairs = attributes.ListPairs();
    if (pairs.empty()) {
        return;
    }

    auto proxy = GetProxy(object, nullptr);
    Sort(pairs, [] (const auto& lhs, const auto& rhs) {
        return lhs.first < rhs.first;
    });
    for (const auto& [key, value] : pairs) {
        proxy->MutableAttributes()->Set(key, value);
    }
}

std::unique_ptr<TMutation> TObjectManager::CreateExecuteMutation(
    const IYPathServiceContextPtr& context,
    const TAuthenticationIdentity& identity)
{
    NProto::TReqExecute request;
    WriteAuthenticationIdentityToProto(&request, identity);

    auto requestMessage = context->GetRequestMessage();
    for (const auto& part : requestMessage) {
        request.add_request_parts(part.Begin(), part.Size());
    }

    auto mutation = CreateMutation(Bootstrap_->GetHydraFacade()->GetHydraManager(), request);
    mutation->SetHandler(BIND_NO_PROPAGATE(
        &TObjectManager::HydraExecuteLeader,
        MakeStrong(this),
        identity,
        context));
    return mutation;
}

std::unique_ptr<TMutation> TObjectManager::CreateDestroyObjectsMutation(const NProto::TReqDestroyObjects& request)
{
    return CreateMutation(
        Bootstrap_->GetHydraFacade()->GetHydraManager(),
        request,
        &TObjectManager::HydraDestroyObjects,
        this);
}

TFuture<void> TObjectManager::GCCollect()
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    return GarbageCollector_->Collect();
}

TObject* TObjectManager::CreateObject(
    TObjectId hintId,
    EObjectType type,
    IAttributeDictionary* attributes)
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    const auto& handler = GetHandlerOrThrow(type);
    auto flags = handler->GetFlags();
    if (None(flags & ETypeFlags::Creatable)) {
        THROW_ERROR_EXCEPTION("Objects of type %Qlv cannot be created explicitly",
            type);
    }

    if (hintId.operator bool() != IsHiveMutation()) {
        if (hintId) {
            YT_TLOG_ALERT("Hint ID specified while creating object not via Hive")
                .With("HintId", hintId)
                .With("ObjectType", type);
        } else {
            YT_TLOG_ALERT("Hint ID was not specified while creating object via Hive")
                .With("ObjectType", type);
        }
    }

    auto replicate = Any(flags & ETypeFlags::ReplicateCreate) && !hintId;

    const auto& securityManager = Bootstrap_->GetSecurityManager();
    auto* user = securityManager->GetAuthenticatedUser();

    auto* schema = FindSchema(type);
    if (schema) {
        securityManager->ValidatePermission(schema, user, EPermission::Create);
    }

    IAttributeDictionaryPtr attributeHolder;
    if (schema && schema->GetAttributes()) {
        attributeHolder = CreateEphemeralAttributes();
        for (const auto& [key, value] : schema->GetAttributes()->Attributes()) {
            attributeHolder->SetYson(key, value);
        }
        if (attributes) {
            auto attributeMap = PatchNode(attributeHolder->ToMap(), attributes->ToMap());
            attributeHolder = IAttributeDictionary::FromMap(attributeMap->AsMap());
        }
        attributes = attributeHolder.Get();
    } else if (!attributes) {
        attributeHolder = CreateEphemeralAttributes();
        attributes = attributeHolder.Get();
    }

    // ITypeHandler::CreateObject may modify the attributes.
    IAttributeDictionaryPtr replicatedAttributes;
    if (replicate) {
        replicatedAttributes = attributes->Clone();
    }

    auto* object = handler->CreateObject(hintId, attributes);

    // COMPAT(aleksandra-zh): medium replication hotfix.
    if (replicate && IsMediumType(type)) {
        auto* medium = object->As<TMedium>();
        replicatedAttributes->Set("index", medium->GetIndex());
    }

    // NB: two-phase object creation/removal depends on the foreign flag.
    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    if (object->GetNativeCellTag() != multicellManager->GetCellTag() && !IsAlienType(type)) {
        object->SetForeign();
    }

    if (Any(flags & ETypeFlags::TwoPhaseCreation) &&
        (object->IsForeign() || !handler->GetReplicationCellTags(object).empty()))
    {
        object->SetLifeStage(EObjectLifeStage::CreationStarted);
        object->ResetLifeStageVoteCount();
        YT_VERIFY(object->IncrementLifeStageVoteCount() == 1);
        YT_TLOG_DEBUG("Two-phase object creation started")
            .With("ObjectId", object->GetId());
    } else {
        object->SetLifeStage(EObjectLifeStage::CreationCommitted);
    }

    YT_VERIFY(object->GetObjectRefCounter() == 1);

    if (auto lifeStage = attributes->Find<EObjectLifeStage>("life_stage")) {
        attributes->Remove("life_stage");
        object->SetLifeStage(*lifeStage);
    }

    try {
        FillAttributes(object, *attributes);
    } catch (const std::exception& ex) {
        YT_TLOG_DEBUG("Failed to fill object attributes")
            .With("ObjectId", object->GetId())
            .With(ex);
        // TODO(babenko): think of better way
        UnrefObject(object);
        throw;
    }

    if (auto acd = handler->FindAcd(object)) {
        acd.AsMutable()->SetOwner(user);
    }

    if (replicate) {
        NProto::TReqCreateForeignObject replicationRequest;
        ToProto(replicationRequest.mutable_object_id(), object->GetId());
        replicationRequest.set_type(ToProto(type));
        ToProto(replicationRequest.mutable_object_attributes(), *replicatedAttributes);
        multicellManager->PostToMasters(replicationRequest, handler->GetReplicationCellTags(object));
    }

    if (object->IsForeign() &&
        (Any(flags & ETypeFlags::TwoPhaseCreation) || Any(flags & ETypeFlags::TwoPhaseRemoval)))
    {
        switch (object->GetLifeStage()) {
            case EObjectLifeStage::RemovalPreCommitted:
                object->SetLifeStage(EObjectLifeStage::RemovalStarted);
                [[fallthrough]];

            case EObjectLifeStage::RemovalStarted:
                CheckRemovingObjectRefCounter(object);
                break;

            case EObjectLifeStage::RemovalAwaitingCellsSync: {
                if (auto refCounter = object->GetObjectRefCounter(/*flushUnrefs*/ true); refCounter != 1) {
                    YT_TLOG_ALERT("Forcibly advanced life stage of an object with an unexpected reference counter")
                        .With("ObjectId", GetObjectId(object))
                        .With("RefCounter", refCounter)
                        .With("LifeStage", object->GetLifeStage());
                }
                object->SetLifeStage(EObjectLifeStage::RemovalPreCommitted);
                break;
            }

            default:
                ConfirmObjectLifeStageToNativeMasterCell(object);
        }
    }

    return object;
}

std::optional<TObject*> TObjectManager::FindObjectByAttributes(
    EObjectType type,
    const IAttributeDictionary* attributes)
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    const auto& handler = GetHandlerOrThrow(type);
    return handler->FindObjectByAttributes(attributes);
}

void TObjectManager::ConfirmObjectLifeStageToNativeMasterCell(TObject* object)
{
    if (!object->IsForeign()) {
        YT_TLOG_ALERT("Detected an attempt to send object life stage confirmation from non-foreign cell")
            .With("ObjectId", object->GetId());
        return;
    }

    auto lifeStage = object->GetLifeStage();
    if (lifeStage == EObjectLifeStage::CreationCommitted ||
        lifeStage == EObjectLifeStage::RemovalCommitted)
    {
        return;
    }

    YT_TLOG_DEBUG("Confirming object life stage to native master cell")
        .With("ObjectId", object->GetId())
        .With("LifeStage", lifeStage);

    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    NProto::TReqConfirmObjectLifeStage request;
    ToProto(request.mutable_object_id(), object->GetId());
    request.set_cell_tag(ToProto(multicellManager->GetCellTag()));
    multicellManager->PostToMaster(request, object->GetNativeCellTag());
}

void TObjectManager::AdvanceObjectLifeStageAtForeignMasterCells(TObject* object)
{
    YT_TLOG_ALERT_UNLESS(object->IsNative(), "Object life stage advancement initiated on non-native cell")
        .With("ObjectId", object->GetId());

    const auto& handler = GetHandler(object);
    auto replicationCellTags = handler->GetReplicationCellTags(object);

    YT_TLOG_DEBUG("Advancing object life stage at foreign master cells")
        .With("ObjectId", object->GetId())
        .With("LifeStage", object->GetLifeStage())
        .With("CellTags", replicationCellTags);

    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    NProto::TReqAdvanceObjectLifeStage advanceRequest;
    ToProto(advanceRequest.mutable_object_id(), object->GetId());
    advanceRequest.set_new_life_stage(ToProto(object->GetLifeStage()));
    multicellManager->PostToMasters(advanceRequest, replicationCellTags);
}

TObject* TObjectManager::ResolvePathToLocalObject(
    const TYPath& path,
    const std::optional<std::string>& service,
    const std::optional<std::string>& method,
    TTransaction* transaction,
    const TResolvePathOptions& options)
{
    TPathResolver resolver(
        Bootstrap_,
        service,
        method,
        path,
        transaction);

    auto result = resolver.Resolve(TPathResolverOptions{
        .EnablePartialResolve = options.EnablePartialResolve,
    });
    const auto* payload = std::get_if<TPathResolver::TLocalObjectPayload>(&result.Payload);
    if (!payload) {
        THROW_ERROR_EXCEPTION("%v is not a local object",
            path);
    }

    return payload->Object;
}

TObject* TObjectManager::ResolvePathToObject(
    const TYPath& path,
    const std::optional<std::string>& service,
    const std::optional<std::string>& method,
    TTransaction* transaction,
    const TResolvePathOptions& options)
{
    TPathResolver resolver(
        Bootstrap_,
        service,
        method,
        path,
        transaction);

    auto result = resolver.Resolve(TPathResolverOptions{
        .EnablePartialResolve = options.EnablePartialResolve,
    });

    return Visit(
        result.Payload,
        [] (const TPathResolver::TLocalObjectPayload& payload) {
            return payload.Object;
        },
        [] (const TPathResolver::TRemoteObjectRedirectPayload&) -> TObject* {
            return nullptr;
        },
        [] (const TPathResolver::TSequoiaRedirectPayload&) -> TObject* {
            return nullptr;
        },
        [&] (const TPathResolver::TMissingObjectPayload&) -> TObject* {
            THROW_ERROR_EXCEPTION("Failed to resolve path %v, object is missing", path);
        });
}

TObjectId TObjectManager::ResolvePathToObjectId(
    const TYPath& path,
    const std::optional<std::string>& method,
    const std::optional<std::string>& service,
    NTransactionServer::TTransaction* transaction,
    const TResolvePathOptions& options)
{
    TPathResolver resolver(
        Bootstrap_,
        service,
        method,
        path,
        transaction);

    auto result = resolver.Resolve(TPathResolverOptions{
        .EnablePartialResolve = options.EnablePartialResolve,
    });

    return Visit(
        result.Payload,
        [] (const TPathResolver::TLocalObjectPayload& payload) {
            return payload.Object->GetId();
        },
        [] (const TPathResolver::TRemoteObjectRedirectPayload& payload) {
            return payload.ObjectId;
        },
        [&] (const auto&) -> TObjectId {
            THROW_ERROR_EXCEPTION("Failed to resolve path %v, object is either missing or lies in Sequoia", path);
        });
}

auto TObjectManager::ResolveObjectIdsToPaths(const std::vector<TVersionedObjectId>& objectIds)
    -> TFuture<std::vector<TErrorOr<TVersionedObjectPath>>>
{
    if (objectIds.empty()) {
        return MakeFuture<std::vector<TErrorOr<TVersionedObjectPath>>>({});
    }

    struct TOriginRequestInfo
    {
        TTransactionId TransactionId;
        int OriginIndex;
    };

    struct TPerCellRequest
    {
        TObjectServiceProxy::TReqExecuteBatchPtr Batch;
        std::vector<TOriginRequestInfo> OriginRequestInfos;
    };
    TCompactFlatMap<TCellTag, TPerCellRequest, MaxSecondaryMasterCells> perCellRequests;

    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    for (int index : std::views::iota(0, std::ssize(objectIds))) {
        const auto& [objectId, transactionId] = objectIds[index];
        auto cellTag = CellTagFromId(objectId);
        auto it = perCellRequests.find(cellTag);
        if (it == perCellRequests.end()) {
            it = EmplaceOrCrash(
                perCellRequests,
                cellTag,
                TPerCellRequest{
                    .Batch = TObjectServiceProxy::FromDirectMasterChannel(
                        multicellManager->GetMasterChannelOrThrow(cellTag, EPeerKind::Follower))
                        .ExecuteBatch(),
                    .OriginRequestInfos = {},
                });
        }
        auto& request = it->second;
        request.OriginRequestInfos.emplace_back(transactionId, index);
        auto req = TCypressYPathProxy::Get(FromObjectId(objectId) + "/@path");
        SetTransactionId(req, transactionId);
        SetAllowResolveFromSequoiaObject(req, true);
        request.Batch->AddRequest(req);
    }

    auto results = std::make_shared<std::vector<TErrorOr<TVersionedObjectPath>>>(objectIds.size());
    std::vector<TFuture<void>> perCellFutures;
    perCellFutures.reserve(perCellRequests.size());
    for (auto& [cellTag, request] : perCellRequests) {
        perCellFutures.push_back(request.Batch->Invoke().Apply(
            BIND([
                cellTag,
                originRequestInfos = std::move(request.OriginRequestInfos),
                results
            ] (const TErrorOr<TObjectServiceProxy::TRspExecuteBatchPtr>& responsesOrError) {
                if (!responsesOrError.IsOK()) {
                    auto error = TError("Error requesting object paths from master cell %v", cellTag)
                        .With(responsesOrError);
                    for (const auto& [transactionId, index] : originRequestInfos) {
                        (*results)[index] = error;
                    }
                    return;
                }

                const auto& responses = responsesOrError.Value();
                YT_VERIFY(responses->GetResponseCount() == std::ssize(originRequestInfos));

                for (int index : std::views::iota(0, responses->GetResponseCount())) {
                    const auto& responseOrError = responses->GetResponse<TYPathProxy::TRspGet>(index);
                    auto [transactionId, originIndex] = originRequestInfos[index];
                    auto& result = (*results)[originIndex];
                    if (!responseOrError.IsOK()) {
                        result = TError(responseOrError);
                    } else {
                        result = TVersionedObjectPath{
                            .Path = ConvertTo<TYPath>(TYsonString(responseOrError.Value()->value())),
                            .TransactionId = transactionId,
                        };
                    }
                }
            })));
    }

    return AllSucceeded(std::move(perCellFutures))
        .Apply(BIND([results = std::move(results)] () mutable {
            return std::move(*results);
        }));
}

void TObjectManager::ValidatePrerequisites(
    const NRpc::NProto::TRequestHeader& requestHeader,
    const std::string& service,
    const std::string& method,
    TObjectId targetObjectId,
    const std::vector<TObjectId>& additionalObjectIds,
    const NObjectClient::NProto::TPrerequisitesExt& prerequisites)
{
    const auto& transactionManager = Bootstrap_->GetTransactionManager();
    const auto& cypressManager = Bootstrap_->GetCypressManager();

    auto validatePrerequisiteTransaction = [&] (TTransactionId transactionId) {
        auto* transaction = transactionManager->FindTransaction(transactionId);
        if (!IsObjectAlive(transaction)) {
            ThrowPrerequisiteCheckFailedNoSuchTransaction(transactionId);
        }
        if (transaction->GetPersistentState() != ETransactionState::Active) {
            THROW_ERROR_EXCEPTION(
                NObjectClient::EErrorCode::PrerequisiteCheckFailed,
                "Prerequisite check failed: transaction %v is not active",
                transactionId);
        }
    };

    for (const auto& prerequisite : prerequisites.transactions()) {
        auto transactionId = FromProto<TTransactionId>(prerequisite.transaction_id());
        validatePrerequisiteTransaction(transactionId);
    }

    auto transactionIdForPrerequisiteResolve = GetTransactionId(requestHeader);
    auto* transactionForPrerequisiteResolve = transactionManager->FindTransaction(transactionIdForPrerequisiteResolve);
    for (const auto& prerequisite : prerequisites.revisions()) {
        const auto& path = prerequisite.path();
        auto revision = FromProto<TRevision>(prerequisite.revision());

        TCypressNode* trunkNode;
        try {
            if (prerequisite.has_resolved_node_id_hint()) {
                auto nodeId = FromProto<TObjectId>(prerequisite.resolved_node_id_hint());
                trunkNode = cypressManager->GetNodeOrThrow(TVersionedNodeId(nodeId));
            } else {
                trunkNode = cypressManager->ResolvePathToTrunkNode(path, service, method, transactionForPrerequisiteResolve);
            }
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION(
                NObjectClient::EErrorCode::PrerequisiteCheckFailed,
                "Prerequisite check failed: failed to resolve path %v",
                path)
                .With(ex);
        }
        // Remote plugin content changes are not reflected in the Cypress revision.
        if (trunkNode->GetType() == EObjectType::Plugin) {
            THROW_ERROR_EXCEPTION(
                NObjectClient::EErrorCode::PrerequisiteCheckFailed,
                "Prerequisite check failed: revision prerequisites are not supported for plugin nodes")
                .With("path", path)
                .With("node_id", trunkNode->GetId());
        }

        if (GetDynamicConfig()->ProhibitPrerequisiteRevisionsDifferFromExecutionPaths) {
            ValidatePrerequisiteRevisionPaths(requestHeader, targetObjectId, additionalObjectIds, trunkNode->GetId())
                .ThrowOnError();
        }

        if (trunkNode->GetRevision() != revision) {
            THROW_ERROR_EXCEPTION(
                NObjectClient::EErrorCode::PrerequisiteCheckFailed,
                "Prerequisite check failed: node %v revision mismatch: expected %x, found %x",
                path,
                revision,
                trunkNode->GetRevision());
        }
    }
}

TFuture<TSharedRefArray> TObjectManager::ForwardObjectRequest(
    const TSharedRefArray& requestMessage,
    TCellTag cellTag,
    EPeerKind peerKind,
    bool* timeoutReserved)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    NRpc::NProto::TRequestHeader header;
    YT_VERIFY(TryParseRequestHeader(requestMessage, &header));

    auto requestId = FromProto<TRequestId>(header.request_id());
    const auto& ypathExt = header.GetExtension(NYTree::NProto::TYPathHeaderExt::ypath_header_ext);

    if (auto mutationId = GetMutationId(header)) {
        SetMutationId(&header, GenerateNextForwardedMutationId(mutationId), header.retry());
    }

    auto timeout = ComputeForwardingTimeout(
        FromProto<TDuration>(header.timeout()),
        YT_OPTIONAL_FROM_PROTO(header, start_time, TInstant),
        Bootstrap_->GetConfig()->ObjectService->ForwardedRequestTimeoutReserve,
        timeoutReserved);

    auto identity = ParseAuthenticationIdentityFromProto(header);

    auto forwardedRequestMessage = SetRequestHeader(requestMessage, header);

    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    auto proxy = TObjectServiceProxy::FromDirectMasterChannel(
        multicellManager->GetMasterChannelOrThrow(cellTag, peerKind));
    // TODO(nadya02): Set the correct timeout here.
    proxy.SetDefaultTimeout(NRpc::HugeDoNotUseRpcRequestTimeout);
    auto batchReq = proxy.ExecuteBatchNoBackoffRetries();
    batchReq->SetOriginalRequestId(requestId);
    batchReq->SetTimeout(timeout);
    batchReq->AddRequestMessage(std::move(forwardedRequestMessage));
    SetAuthenticationIdentity(batchReq, identity);

    YT_TLOG_DEBUG("Forwarding object request")
        .WithFormat("RequestId", "%v -> %v", requestId, batchReq->GetRequestId())
        .With("Service", header.service())
        .With("Method", header.method())
        .With("Path", ypathExt.target_path())
        .With("AuthenticationIdentity", identity)
        .With("Mutating", ypathExt.mutating())
        .With("CellTag", cellTag)
        .With("ChannelKind", peerKind);

    return batchReq->Invoke().Apply(BIND([=] (const TObjectServiceProxy::TErrorOrRspExecuteBatchPtr& batchRspOrError) {
        if (!batchRspOrError.IsOK()) {
            YT_TLOG_DEBUG("Forwarded request failed")
                .WithFormat("RequestId", "%v -> %v", requestId, batchReq->GetRequestId())
                .With(batchRspOrError);
            auto error = TError(NObjectClient::EErrorCode::ForwardedRequestFailed, "Forwarded request failed")
                .With(batchRspOrError);
            return CreateErrorResponseMessage(requestId, batchRspOrError);
        }

        YT_TLOG_DEBUG("Object request forwarding succeeded")
            .With("RequestId", requestId);

        const auto& batchRsp = batchRspOrError.Value();
        return batchRsp->GetResponseMessage(0);
    }));
}

void TObjectManager::ReplicateObjectCreationToSecondaryMaster(
    TObject* object,
    TCellTag cellTag)
{
    if (!IsObjectAlive(object)) {
        return;
    }

    const auto& handler = GetHandler(object);
    YT_TLOG_ALERT_UNLESS(
        Any(handler->GetFlags() & ETypeFlags::ReplicateCreate),
        "Detected an attempt to replicate creation of an object that has creation replication disabled")
        .With("ObjectId", object->GetId());

    auto replicationCellTags = handler->GetReplicationCellTags(object);
    auto shouldReplicate = replicationCellTags.contains(cellTag);
    if (object->IsBuiltin()) {
        if (!shouldReplicate) {
            YT_TLOG_DEBUG("Skipped replicating builtin object mandatory attributes since destination cell is absent from replication cells")
                .With("ObjectId", object->GetId())
                .With("CellTag", cellTag)
                .With("ReplicationCellTags", replicationCellTags);
            return;
        }

        // Builtin objects are already created at secondary masters,
        // so we just replicate mandatory attributes here.
        DoReplicateObjectAttributesToSecondaryMaster(object, cellTag, /*mandatory*/ true);
    } else {
        if (!shouldReplicate) {
            YT_TLOG_DEBUG("Skipped replicating object creation since destination cell is absent from replication cells")
                .With("ObjectId", object->GetId())
                .With("CellTag", cellTag)
                .With("ReplicationCellTags", replicationCellTags);
            return;
        }

        NProto::TReqCreateForeignObject request;
        ToProto(request.mutable_object_id(), object->GetId());
        request.set_type(ToProto(object->GetType()));
        auto replicatedAttributes = GetReplicatedAttributes(object, /*mandatory*/ true, /*writableOnly*/ false);
        ToProto(request.mutable_object_attributes(), *replicatedAttributes);

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        multicellManager->PostToMaster(request, cellTag);
    }
}

void TObjectManager::ReplicateObjectAttributesToSecondaryMaster(
    TObject* object,
    TCellTag cellTag)
{
    if (!IsObjectAlive(object)) {
        return;
    }

    const auto& handler = GetHandler(object);
    YT_TLOG_ALERT_UNLESS(
        Any(handler->GetFlags() & ETypeFlags::ReplicateAttributes),
        "Detected an attempt to replicate attributes of an object that has attribute replication disabled")
        .With("ObjectId", object->GetId());

    auto replicationCellTags = handler->GetReplicationCellTags(object);
    if (!replicationCellTags.contains(cellTag)) {
        YT_TLOG_DEBUG("Skipped replicating object attributes since destination cell is absent from replication cells")
            .With("ObjectId", object->GetId())
            .With("CellTag", cellTag)
            .With("ReplicationCellTags", replicationCellTags);
        return;
    }

    DoReplicateObjectAttributesToSecondaryMaster(object, cellTag, /*mandatory*/ false);
}

void TObjectManager::HydraExecuteLeader(
    const TAuthenticationIdentity& identity,
    const IYPathServiceContextPtr& rpcContext,
    TMutationContext* mutationContext)
{
    TWallTimer timer;

    TCodicilGuard codicilGuard([&] (TCodicilFormatter* formatter) {
        formatter->AppendString("User: ");
        formatter->AppendString(identity.User);
        if (!identity.UserTag.empty() && identity.UserTag != identity.User) {
            formatter->AppendString(", UserTag: ");
            formatter->AppendString(identity.UserTag);
        }

        formatter->AppendString(", Method: ");
        formatter->AppendString(rpcContext->GetService());
        formatter->AppendString(".");
        formatter->AppendString(rpcContext->GetMethod());

        {
            const auto& ypathExt = rpcContext->RequestHeader().GetExtension(NYTree::NProto::TYPathHeaderExt::ypath_header_ext);
            formatter->AppendString(", TargetPath: ");
            formatter->AppendString(ypathExt.target_path());

            if (ypathExt.has_original_target_path()) {
                formatter->AppendString(", OriginalTargetPath: ");
                formatter->AppendString(ypathExt.original_target_path());
            }

            if (ypathExt.additional_paths_size() > 0) {
                formatter->AppendString(", AdditionalPaths: [");
                for (int index = 0; index < ypathExt.additional_paths_size(); ++index) {
                    if (index > 0) {
                        formatter->AppendString(", ");
                    }
                    formatter->AppendString(ypathExt.additional_paths(index));
                }
                formatter->AppendString("]");
            }
        }

        if (auto transactionId = GetTransactionId(rpcContext)) {
            formatter->AppendString(", TransactionId: ");
            formatter->AppendGuid(transactionId);
        }
    });

    auto mutationId = rpcContext->GetMutationId();
    if (mutationId && MutationIdempotizer_->IsMutationApplied(mutationId)) {
        // Usually, the response keeper protects us from duplicate mutations,
        // since no request can be executed while another request is in between
        // its "begin" and "end".
        //
        // However, a boomerang may return in precisely that (unfortunate)
        // interval. If the boomerang's "begin" has been lost due to a recent
        // leader change, we get here.

        auto errorResponse = TError("Mutation is already applied, probably the request kept retrying for too long")
            .With("mutation_id", mutationId);

        rpcContext->Reply(errorResponse);

        const auto& hydraFacade = Bootstrap_->GetHydraFacade();
        const auto& responseKeeper = hydraFacade->GetResponseKeeper();
        if (auto setResponseKeeperPromise = responseKeeper->EndRequest(mutationId, NRpc::CreateErrorResponseMessage(errorResponse))) {
            setResponseKeeperPromise();
        }

        YT_TLOG_WARNING("Duplicate mutation application skipped")
            .With("MutationId", mutationId);

        return;
    }

    std::optional<NTracing::TChildTraceContextGuard> traceContextGuard;
    if (auto* traceContext = NTracing::TryGetCurrentTraceContext()) {
        traceContextGuard.emplace(
            traceContext,
            ConcatToString(TStringBuf("YPathWrite:"), rpcContext->GetService(), TStringBuf("."), rpcContext->GetMethod()));
    }

    const auto& sequoiaConfig = Bootstrap_->GetDynamicConfig()->SequoiaManager;

    std::optional<TSequoiaRevisionGuard> sequoiaRevisionGuard;
    if (!sequoiaConfig->ShouldUseSequoiaRevisions() && !GetCurrentSequoiaRevision()) {
        sequoiaRevisionGuard.emplace(TSequoiaRevisionDisabled{});
    }

    const auto& securityManager = Bootstrap_->GetSecurityManager();

    TUser* user = nullptr;
    try {
        TAuthenticatedUserGuard userGuard(securityManager, identity);
        user = userGuard.GetUser();
        ExecuteVerb(RootService_, rpcContext);
    } catch (const std::exception& ex) {
        rpcContext->Reply(TError(ex));
    }

    if (!IsRecovery()) {
        securityManager->ChargeUser(user, {EUserWorkloadType::Write, 1, timer.GetElapsedTime()});
    }

    if (mutationId && !mutationContext->GetResponseKeeperSuppressed()) {
        MutationIdempotizer_->SetMutationApplied(mutationId);

        const auto& hydraFacade = Bootstrap_->GetHydraFacade();
        const auto& responseKeeper = hydraFacade->GetResponseKeeper();
        // NB: Context must already be replied by now.
        const auto& error = rpcContext->GetError();
        if (auto setResponseKeeperPromise = error.IsOK()
            ? responseKeeper->EndRequest(mutationId, rpcContext->GetResponseMessage())
            : responseKeeper->EndRequest(mutationId, CreateErrorResponseMessage(error)))
        {
            setResponseKeeperPromise();
        }
    }
}

void TObjectManager::HydraExecuteFollower(NProto::TReqExecute* request)
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    TSharedRefArrayBuilder requestMessageBuilder(request->request_parts_size());
    for (const auto& part : request->request_parts()) {
        requestMessageBuilder.Add(TSharedRef::FromString(part));
    }

    auto requestMessage = requestMessageBuilder.Finish();

    auto context = CreateYPathContext(
        std::move(requestMessage),
        ObjectServerLogger(),
        NLogging::ELogLevel::Debug);

    // If request was sent via Hive all resolve validation is already done.
    if (NHiveServer::IsHiveMutation()) {
        SetAllowResolveFromSequoiaObject(&context->RequestHeader(), true);
    }

    auto identity = ParseAuthenticationIdentityFromProto(*request);

    HydraExecuteLeader(identity, context, GetCurrentMutationContext());
}

TFuture<void> TObjectManager::DestroyObjects(std::vector<TObjectId> objectIds)
{
    const auto& sequoiaConfig = Bootstrap_->GetConfigManager()->GetConfig()->SequoiaManager;

    auto sequoiaRequest = std::make_unique<NProto::TReqDestroyObjects>();
    NProto::TReqDestroyObjects nonSequoiaRequest;
    for (auto objectId : objectIds) {
        const auto& handler = GetHandler(TypeFromId(objectId));
        auto* object = handler->FindObject(objectId);
        if (!object) {
            // Looks OK.
            continue;
        }
        if (sequoiaConfig->Enable && IsSequoiaId(objectId)) {
            ToProto(sequoiaRequest->add_object_ids(), objectId);
        } else {
            ToProto(nonSequoiaRequest.add_object_ids(), objectId);
        }
    }

    std::vector<TFuture<void>> futures;
    futures.reserve(2);
    if (!nonSequoiaRequest.object_ids().empty()) {
        futures.push_back(CreateDestroyObjectsMutation(nonSequoiaRequest)
            ->CommitAndLog(Logger())
            .AsVoid());
    }
    if (!sequoiaRequest->object_ids().empty()) {
        futures.push_back(DestroySequoiaObjects(std::move(sequoiaRequest)));
    }

    return AllSucceeded(std::move(futures))
        .AsVoid();
}

void TObjectManager::HydraPrepareDestroyObjects(
    TTransaction* /*transaction*/,
    NProto::TReqDestroyObjects* request,
    const NTransactionSupervisor::TTransactionPrepareOptions& options)
{
    YT_VERIFY(options.Persistent);
    YT_VERIFY(options.LatePrepare);

    for (auto protoId : request->object_ids()) {
        auto id = FromProto<TObjectId>(protoId);
        auto type = TypeFromId(id);
        const auto& handler = GetHandler(type);
        auto* object = handler->FindObject(id);
        if (!object || object->GetObjectRefCounter(/*flushUnrefs*/ true) > 0) {
            THROW_ERROR_EXCEPTION("Object %v is no longer a zombie", id);
        }
    }

    DoDestroyObjects(request);
}

TFuture<void> TObjectManager::DestroySequoiaObjects(std::unique_ptr<NProto::TReqDestroyObjects> request)
{
    return Bootstrap_
        ->GetRootSequoiaClient()
        ->StartTransaction(
            ESequoiaTransactionType::ObjectDestruction,
            /*options*/ {},
            TSequoiaTransactionOptions{.Features = Bootstrap_->GetSequoiaManager()->GetSequoiaTransactionFeatures()})
        .Apply(BIND([request = std::move(request), this, this_ = MakeStrong(this)] (const ISequoiaTransactionPtr& transaction) mutable {
            const auto& features = transaction->GetFeatures();
            auto useFineGrainedOrderingTags = features.UseFineGrainedOrderingTags.value_or(false);

            THashSet<std::string> tags;
            for (const auto& protoId : request->object_ids()) {
                auto id = FromProto<TObjectId>(protoId);
                auto type = TypeFromId(id);
                const auto& handler = GetHandler(type);
                auto* object = handler->FindObject(id);
                if (!object) {
                    continue;
                }
                handler->DestroySequoiaObject(object, transaction);

                if (useFineGrainedOrderingTags) {
                    tags.insert(ToString(id));
                }
            }

            if (features.UseCoarseGrainedOrderingTags.value_or(true)) {
                transaction->AddStrongOrderingTags(Bootstrap_->GetCellTag(), {NApi::NNative::SequoiaCypressOrderingTag});
            }
            if (useFineGrainedOrderingTags) {
                transaction->AddStrongOrderingTags(Bootstrap_->GetCellTag(), tags);
            }

            transaction->AddTransactionAction(
                Bootstrap_->GetCellTag(),
                NTransactionClient::MakeTransactionActionData(*request));

            NApi::TTransactionCommitOptions commitOptions{
                .CoordinatorCellId = Bootstrap_->GetCellId(),
                .CoordinatorPrepareMode = NApi::ETransactionCoordinatorPrepareMode::Late,
            };
            return transaction->Commit(commitOptions);
        }).AsyncVia(EpochAutomatonInvoker_));
}

void TObjectManager::DoDestroyObjects(NProto::TReqDestroyObjects* request) noexcept
{
    YT_VERIFY(HasMutationContext());

    // NB: Ordered map is a must to make the behavior deterministic.
    std::map<TCellTag, NProto::TReqUnrefExportedObjects> crossCellRequestMap;
    auto getCrossCellRequest = [&] (TObjectId id) -> NProto::TReqUnrefExportedObjects& {
        return crossCellRequestMap[CellTagFromId(id)];
    };

    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    for (const auto& protoId : request->object_ids()) {
        auto id = FromProto<TObjectId>(protoId);
        auto type = TypeFromId(id);

        const auto& handler = GetHandler(type);
        auto* object = handler->FindObject(id);
        if (!object || object->GetObjectRefCounter(/*flushUnrefs*/ true) > 0) {
            continue;
        }

        if (object->IsForeign() && object->GetImportRefCounter() > 0) {
            auto& crossCellRequest = getCrossCellRequest(id);
            crossCellRequest.set_cell_tag(ToProto(multicellManager->GetCellTag()));
            auto* entry = crossCellRequest.add_entries();
            ToProto(entry->mutable_object_id(), id);
            entry->set_import_ref_counter(object->GetImportRefCounter());
        }

        // NB: The order of Dequeue/Destroy/CheckEmpty calls matters.
        // CheckEmpty will raise CollectPromise_ when GC queue becomes empty.
        // To enable cascaded GC sweep we don't want this to happen
        // if some ids are added during DestroyObject.
        GarbageCollector_->DestroyZombie(object);
        ++DestroyedObjects_;

        YT_TLOG_DEBUG("Object destroyed")
            .With("Type", type)
            .With("Id", id);
    }

    for (const auto& [cellTag, perCellRequest] : crossCellRequestMap) {
        multicellManager->PostToMaster(perCellRequest, cellTag);
        YT_TLOG_DEBUG("Requesting to unreference imported objects")
            .With("CellTag", cellTag)
            .With("Count", perCellRequest.entries_size());
    }

    GarbageCollector_->CheckEmpty();
}

void TObjectManager::HydraDestroyObjects(NProto::TReqDestroyObjects* request)
{
    DoDestroyObjects(request);
}

void TObjectManager::HydraCreateForeignObject(NProto::TReqCreateForeignObject* request) noexcept
{
    auto objectId = FromProto<TObjectId>(request->object_id());
    auto type = EObjectType(request->type());

    auto attributes = request->has_object_attributes()
        ? FromProto(request->object_attributes())
        : CreateEphemeralAttributes();

    CreateObject(
        objectId,
        type,
        attributes.Get());

    YT_TLOG_DEBUG("Foreign object created")
        .With("Id", objectId)
        .With("Type", type);
}

void TObjectManager::HydraRemoveForeignObject(NProto::TReqRemoveForeignObject* request) noexcept
{
    auto objectId = FromProto<TObjectId>(request->object_id());

    auto* object = FindObject(objectId);
    if (!IsObjectAlive(object)) {
        YT_TLOG_DEBUG("Attempt to remove a non-existing foreign object")
            .With("ObjectId", objectId);
        return;
    }

    if (object->GetLifeStage() != EObjectLifeStage::CreationCommitted) {
        YT_TLOG_ALERT("Requested to remove a foreign object with inappropriate life stage")
            .With("ObjectId", objectId)
            .With("LifeStage", object->GetLifeStage());
        return;
    }

    YT_TLOG_DEBUG("Removing foreign object")
        .With("ObjectId", objectId)
        .With("RefCounter", object->GetObjectRefCounter());

    const auto& handler = GetHandler(object);
    if (Any(handler->GetFlags() & ETypeFlags::TwoPhaseRemoval)) {
        object->SetLifeStage(EObjectLifeStage::RemovalStarted);
        CheckRemovingObjectRefCounter(object);
    } else {
        object->SetLifeStage(EObjectLifeStage::RemovalCommitted);
        DoRemoveObject(object);
    }
}

void TObjectManager::HydraUnrefExportedObjects(NProto::TReqUnrefExportedObjects* request) noexcept
{
    auto cellTag = FromProto<TCellTag>(request->cell_tag());

    for (const auto& entry : request->entries()) {
        auto objectId = FromProto<TObjectId>(entry.object_id());
        auto importRefCounter = entry.import_ref_counter();

        auto* object = FindObject(objectId);

        if (!IsObjectAlive(object)) {
            YT_TLOG_ALERT("Requested to unexport non-existing object")
                .With("ObjectId", objectId)
                .With("ImportRefCounter", importRefCounter)
                .With("CellTag", cellTag);
            continue;
        }

        UnrefObject(object, importRefCounter);

        const auto& handler = GetHandler(object);
        handler->UnexportObject(object, cellTag, importRefCounter);
    }

    YT_TLOG_DEBUG("Exported objects unreferenced")
        .With("CellTag", cellTag)
        .With("Count", request->entries_size());
}

void TObjectManager::HydraConfirmObjectLifeStage(NProto::TReqConfirmObjectLifeStage* confirmRequest) noexcept
{
    auto objectId = FromProto<TObjectId>(confirmRequest->object_id());
    auto* object = FindObject(objectId);
    if (!object) {
        YT_TLOG_DEBUG("A non-existing object creation confirmed by foreign cell")
            .With("ObjectId", objectId);
        return;
    }

    YT_TLOG_ALERT_UNLESS(object->IsNative(), "A non-native object creation confirmed by foreign cell")
        .With("ObjectId", objectId);

    auto voteCount = object->IncrementLifeStageVoteCount();
    YT_TLOG_DEBUG("Object life stage confirmed by foreign cell")
        .With("ObjectId", objectId)
        .With("CellTag", confirmRequest->cell_tag())
        .With("VoteCount", voteCount);

    CheckObjectLifeStageVoteCount(object);
}

void TObjectManager::HydraAdvanceObjectLifeStage(NProto::TReqAdvanceObjectLifeStage* request) noexcept
{
    auto objectId = FromProto<TObjectId>(request->object_id());
    auto* object = FindObject(objectId);
    if (!object) {
        YT_TLOG_DEBUG("Life stage advancement for a non-existing object requested by native cell")
            .With("ObjectId", objectId);
        return;
    }

    if (object->IsNative()) {
        YT_TLOG_ALERT("Life stage advancement for a non-foreign object requested by native cell")
            .With("ObjectId", objectId);
        return;
    }

    auto oldLifeStage = object->GetLifeStage();
    auto newLifeStage = FromProto<EObjectLifeStage>(request->new_life_stage());
    object->SetLifeStage(newLifeStage);

    YT_TLOG_DEBUG("Foreign object life stage advanced as requested by native cell")
        .With("ObjectId", objectId)
        .WithFormat("LifeStage", "%v -> %v", oldLifeStage, newLifeStage);

    ConfirmObjectLifeStageToNativeMasterCell(object);

    if (newLifeStage == EObjectLifeStage::RemovalCommitted) {
        DoRemoveObject(object);
    }
}

void TObjectManager::HydraConfirmRemovalAwaitingCellsSyncObjects(NProto::TReqConfirmRemovalAwaitingCellsSyncObjects* request) noexcept
{
    auto objectIds = FromProto<std::vector<TObjectId>>(request->object_ids());
    for (auto objectId : objectIds) {
        auto* object = FindObject(objectId);
        if (!object) {
            YT_TLOG_ALERT("Cells sync confirmed for a non-existing object")
                .With("ObjectId", objectId);
            continue;
        }

        YT_TLOG_ALERT_UNLESS(object->IsNative(), "Cells sync confirmed for a non-native object")
            .With("ObjectId", objectId);

        auto oldLifeStage = object->GetLifeStage();
        if (oldLifeStage != EObjectLifeStage::RemovalAwaitingCellsSync) {
            YT_TLOG_ALERT("Cells sync confirmed for an object with invalid life stage")
                .With("ObjectId", objectId)
                .With("LifeStage", oldLifeStage);
            continue;
        }

        auto newLifeStage = EObjectLifeStage::RemovalCommitted;
        object->SetLifeStage(newLifeStage);

        YT_TLOG_DEBUG("Object life stage advanced after cells sync")
            .With("ObjectId", objectId)
            .WithFormat("LifeStage", "%v -> %v", oldLifeStage, newLifeStage);

        AdvanceObjectLifeStageAtForeignMasterCells(object);
        GarbageCollector_->UnregisterRemovalAwaitingCellsSyncObject(object);
        DoRemoveObject(object);
    }
}

void TObjectManager::HydraRemoveExpiredRecentlyAppliedMutationIds(NProto::TReqRemoveExpiredRecentlyAppliedMutationIds* /*request*/)
{
    MutationIdempotizer_->RemoveExpiredMutations();
}

void TObjectManager::DoRemoveObject(TObject* object)
{
    YT_TLOG_DEBUG("Object removed")
        .With("ObjectId", object->GetId());
    FlushObjectUnrefs();
    if (auto refCounter = UnrefObject(object); refCounter != 0) {
        YT_TLOG_ALERT("Non-zero reference counter after object removal")
            .With("ObjectId", object->GetId())
            .With("RefCounter", refCounter);
    }
}

void TObjectManager::CheckRemovingObjectRefCounter(TObject* object)
{
    if (object->GetObjectRefCounter(/*flushUnrefs*/ true) != 1) {
        return;
    }

    auto oldLifeStage = object->GetLifeStage();
    YT_VERIFY(oldLifeStage == EObjectLifeStage::RemovalStarted);
    auto newLifeStage = EObjectLifeStage::RemovalPreCommitted;

    object->SetLifeStage(newLifeStage);

    YT_TLOG_DEBUG("Object references released")
        .With("ObjectId", object->GetId())
        .WithFormat("LifeStage", "%v -> %v", oldLifeStage, newLifeStage);

    if (object->IsNative()) {
        object->IncrementLifeStageVoteCount();
        CheckObjectLifeStageVoteCount(object);
    } else {
        ConfirmObjectLifeStageToNativeMasterCell(object);
    }
}

void TObjectManager::CheckObjectLifeStageVoteCount(TObject* object)
{
    YT_VERIFY(HasMutationContext());

    const auto& handler = GetHandler(object);
    auto replicationCellTags = handler->GetReplicationCellTags(object);
    auto votingCellCount = std::ssize(replicationCellTags) + 1;

    while (true) {
        auto voteCount = object->GetLifeStageVoteCount();
        YT_VERIFY(voteCount <= votingCellCount);
        if (voteCount < votingCellCount) {
            break;
        }

        auto oldLifeStage = object->GetLifeStage();
        EObjectLifeStage newLifeStage;
        switch (oldLifeStage) {
            case EObjectLifeStage::CreationStarted:
                newLifeStage = EObjectLifeStage::CreationPreCommitted;
                break;
            case EObjectLifeStage::CreationPreCommitted:
                newLifeStage = EObjectLifeStage::CreationCommitted;
                break;
            case EObjectLifeStage::RemovalStarted:
                YT_ABORT();
                break;
            case EObjectLifeStage::RemovalPreCommitted:
                newLifeStage = EObjectLifeStage::RemovalAwaitingCellsSync;
                break;
            default:
                YT_TLOG_ALERT("Unexpected object life stage")
                    .With("ObjectId", object->GetId())
                    .With("LifeStage", oldLifeStage);
                return;
        }

        object->SetLifeStage(newLifeStage);
        object->ResetLifeStageVoteCount();

        YT_TLOG_DEBUG("Object life stage votes collected; advancing life stage")
            .With("ObjectId", object->GetId())
            .WithFormat("LifeStage", "%v -> %v", oldLifeStage, newLifeStage);

        if (newLifeStage == EObjectLifeStage::RemovalAwaitingCellsSync) {
            YT_TLOG_ALERT_UNLESS(object->IsNative(), "Detected removal awaiting cells sync for non-native object")
                .With("ObjectId", object->GetId());
            GarbageCollector_->RegisterRemovalAwaitingCellsSyncObject(object, replicationCellTags);
        } else {
            AdvanceObjectLifeStageAtForeignMasterCells(object);
            if (newLifeStage == EObjectLifeStage::CreationPreCommitted) {
                object->IncrementLifeStageVoteCount();
            }
        }
    }
}

NProfiling::TTimeCounter* TObjectManager::GetMethodCumulativeExecuteTimeCounter(
    EObjectType type,
    const std::string& method)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto key = std::pair(type, method);
    auto [entryPtr, inserted] = MethodToEntry_
        .FindOrInsert(
            key,
            [&] {
                auto entry = std::make_unique<TMethodEntry>();
                entry->CumulativeExecuteTimeCounter = ObjectServerProfiler()
                    .WithTag("type", FormatObjectType(type))
                    .WithTag("method", method)
                    .TimeCounter("/cumulative_execute_time");
                return entry;
            });
    return &(*entryPtr)->CumulativeExecuteTimeCounter;
}

const TGarbageCollectorPtr& TObjectManager::GetGarbageCollector() const
{
    VerifyPersistentStateRead();

    return GarbageCollector_;
}

void TObjectManager::OnProfiling()
{
    YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

    TSensorBuffer buffer;
    buffer.AddGauge("/zombie_object_count", GarbageCollector_->GetZombieCount());
    buffer.AddGauge("/zombie_cypress_node_count", GarbageCollector_->GetZombieCypressNodeCount());
    buffer.AddGauge("/zombie_chunk_count", GarbageCollector_->GetZombieChunkCount());
    buffer.AddGauge("/ephemeral_ghost_object_count", GarbageCollector_->GetEphemeralGhostCount());
    buffer.AddGauge("/ephemeral_unref_queue_size", GarbageCollector_->GetEphemeralGhostUnrefQueueSize());
    buffer.AddGauge("/weak_ghost_object_count", GarbageCollector_->GetWeakGhostCount());
    buffer.AddGauge("/locked_object_count", GarbageCollector_->GetLockedCount());
    buffer.AddCounter("/created_objects", CreatedObjects_);
    buffer.AddCounter("/destroyed_objects", DestroyedObjects_);
    buffer.AddGauge("/recently_finished_mutation_count", MutationIdempotizer_->RecentlyFinishedMutationCount());
    BufferedProducer_->Update(std::move(buffer));
}

IAttributeDictionaryPtr TObjectManager::GetReplicatedAttributes(
    TObject* object,
    bool mandatory,
    bool writableOnly)
{
    YT_VERIFY(!IsVersionedType(object->GetType()));

    const auto& handler = GetHandler(object);
    auto proxy = handler->GetProxy(object, nullptr);

    auto attributes = CreateEphemeralAttributes();
    THashSet<std::string> replicatedKeys;
    auto replicateKey = [&] (const std::string& key, const TYsonString& value) {
        if (replicatedKeys.insert(key).second) {
            attributes->SetYson(key, value);
        }
    };

    // Check system attributes.
    std::vector<ISystemAttributeProvider::TAttributeDescriptor> descriptors;
    proxy->ListBuiltinAttributes(&descriptors);
    THashSet<std::string> systemAttributeKeys;
    for (const auto& descriptor : descriptors) {
        systemAttributeKeys.insert(descriptor.InternedKey.Unintern());

        if (!descriptor.Replicated) {
            continue;
        }

        if (descriptor.Mandatory != mandatory) {
            continue;
        }

        if (!descriptor.Writable && writableOnly) {
            continue;
        }

        auto value = proxy->FindBuiltinAttribute(descriptor.InternedKey);
        if (value) {
            const auto& key = descriptor.InternedKey.Unintern();
            replicateKey(key, value);
        }
    }

    // Custom attributes aren't supposed to be replicated when replicating object creation.
    if (!mandatory) {
        // Check custom attributes.
        if (const auto* customAttributes = object->GetAttributes()) {
            for (const auto& [key, value] : customAttributes->Attributes()) {
                // Never replicate custom attributes overlaid by system ones.
                if (systemAttributeKeys.contains(key)) {
                    continue;
                }

                replicateKey(key, value);
            }
        }
    }

    return attributes;
}

void TObjectManager::DoReplicateObjectAttributesToSecondaryMaster(
    TObject* object,
    TCellTag cellTag,
    bool mandatory)
{
    auto request = TYPathProxy::Set(FromObjectId(object->GetId()) + "/@");
    auto replicatedAttributes = GetReplicatedAttributes(object, mandatory, /*writableOnly*/ true);
    request->set_value(ToProto(ConvertToYsonString(replicatedAttributes->ToMap())));

    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    multicellManager->PostToMaster(request, cellTag);
}

void TObjectManager::OnReplicateValuesToSecondaryMaster(TCellTag cellTag)
{
    auto schemas = GetValuesSortedByKey(SchemaMap_);
    for (auto* schema : schemas) {
        ReplicateObjectAttributesToSecondaryMaster(schema, cellTag);
    }
}

const TDynamicObjectManagerConfigPtr& TObjectManager::GetDynamicConfig()
{
    return Bootstrap_->GetConfigManager()->GetConfig()->ObjectManager;
}

void TObjectManager::OnDynamicConfigChanged(TDynamicClusterConfigPtr /*oldConfig*/)
{
    ProfilingExecutor_->SetPeriod(GetDynamicConfig()->ProfilingPeriod);
}

////////////////////////////////////////////////////////////////////////////////

IObjectManagerPtr CreateObjectManager(NCellMaster::TBootstrap* bootstrap)
{
    return New<TObjectManager>(bootstrap);
}

IObjectManagerPtr CreateObjectManager(TTestingTag tag, NCellMaster::TBootstrap* bootstrap)
{
    return New<TObjectManager>(tag, bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NObjectServer
