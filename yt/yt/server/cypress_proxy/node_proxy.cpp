#include "node_proxy.h"

#include "access_control.h"
#include "acd_fetcher.h"
#include "bootstrap.h"
#include "dynamic_config_manager.h"
#include "helpers.h"
#include "master_connector.h"
#include "node_proxy_base.h"
#include "path_resolver.h"
#include "sequoia_attribute_fetcher.h"
#include "sequoia_session.h"
#include "sequoia_tree_visitor.h"

#include <yt/yt/server/lib/security_server/access_log.h>
#include <yt/yt/server/lib/security_server/access_log_helpers.h>

#include <yt/yt/server/lib/misc/interned_attributes.h>

#include <yt/yt/server/lib/object_server/helpers.h>

#include <yt/yt/server/lib/sequoia/cypress_transaction.h>
#include <yt/yt/server/lib/sequoia/helpers.h>

#include <yt/yt/ytlib/cell_master_client/cell_directory_synchronizer.h>

#include <yt/yt/ytlib/chunk_client/chunk_owner_ypath_proxy.h>

#include <yt/yt/ytlib/chunk_client/proto/chunk_owner_ypath.pb.h>

#include <yt/yt/ytlib/cypress_client/rpc_helpers.h>

#include <yt/yt/ytlib/cypress_client/proto/cypress_ypath.pb.h>

#include <yt/yt/ytlib/cypress_server/proto/sequoia_actions.pb.h>

#include <yt/yt/ytlib/journal_client/proto/journal_ypath.pb.h>

#include <yt/yt/ytlib/object_client/master_ypath_proxy.h>
#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/ytlib/sequoia_client/helpers.h>
#include <yt/yt/ytlib/sequoia_client/prerequisite_revision.h>
#include <yt/yt/ytlib/sequoia_client/transaction.h>

#include <yt/yt/ytlib/table_client/table_ypath_proxy.h>

#include <yt/yt/ytlib/transaction_client/action.h>
#include <yt/yt/ytlib/transaction_client/helpers.h>

#include <yt/yt/client/chaos_client/replication_card_serialization.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/table_client/public.h>

#include <yt/yt/client/tablet_client/public.h>

#include <yt/yt/core/ypath/helpers.h>

#include <yt/yt/core/yson/writer.h>
#include <yt/yt/core/yson/async_writer.h>
#include <yt/yt/core/yson/protobuf_helpers.h>

#include <yt/yt/core/ypath/token.h>

#include <yt/yt/core/misc/protobuf_helpers.h>
#include <yt/yt/core/ytree/exception_helpers.h>
#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/ypath_detail.h>
#include <yt/yt/core/ytree/ypath_proxy.h>

#include <library/cpp/iterator/zip.h>

#include <stack>

namespace NYT::NCypressProxy {

using namespace NApi;
using namespace NChunkClient;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NObjectClient;
using namespace NRpc;
using namespace NSecurityClient;
using namespace NSecurityServer;
using namespace NSequoiaClient;
using namespace NSequoiaServer;
using namespace NServer;
using namespace NTableClient;
using namespace NTransactionClient;
using namespace NYPath;
using namespace NYson;
using namespace NYTree;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = CypressProxyLogger;

////////////////////////////////////////////////////////////////////////////////

bool IsAccessLogEnabled(IBootstrap* bootstrap)
{
    return bootstrap->GetDynamicConfigManager()->GetConfig()->EnableAccessLog;
}

bool IsRecursiveCopyAccessLogEnabled(IBootstrap* bootstrap)
{
    const auto& config = bootstrap->GetDynamicConfigManager()->GetConfig();
    return config->EnableAccessLog && config->EnableRecursiveCopyAccessLog;
}

#define YT_LOG_ACCESS(context, id, path, ...) \
    do { \
        if (IsAccessLogEnabled(Bootstrap_)) { \
            NSecurityServer::LogAccess((context), (id), (path), SequoiaSession_->GetAccessLogTransactionInfo(), NullMutationId, ##__VA_ARGS__); \
        } \
    } while (false)

#define YT_LOG_ACCESS_IF(predicate, ...) \
    if (predicate) { \
        YT_LOG_ACCESS(__VA_ARGS__); \
    }

////////////////////////////////////////////////////////////////////////////////

// TODO(danilalexeev): YT-25988. Maintain effective ACL for unreachable nodes.
static const auto UnreachableNodeSerializedAcl = NYson::ConvertToYsonString(
    TSerializableAccessControlList{
        .Entries = {
            TSerializableAccessControlEntry(
                ESecurityAction::Allow,
                /*subjects*/ {EveryoneGroupName},
                EPermission::Read)
        },
    });

////////////////////////////////////////////////////////////////////////////////

DECLARE_SUPPORTS_METHOD(Get);
DECLARE_SUPPORTS_METHOD(Set);
DECLARE_SUPPORTS_METHOD(Remove);
DECLARE_SUPPORTS_METHOD(List);
DECLARE_SUPPORTS_METHOD(Exists, TSupportsExistsBase);

IMPLEMENT_SUPPORTS_METHOD(Get)
IMPLEMENT_SUPPORTS_METHOD(Set)
IMPLEMENT_SUPPORTS_METHOD(Remove)
IMPLEMENT_SUPPORTS_METHOD(List)

IMPLEMENT_SUPPORTS_METHOD_RESOLVE(
    Exists,
    {
        context->AnnotateRequest();
        Reply(context, /*exists*/ false);
    })

void TSupportsExists::ExistsAttribute(
    const TYPath& /*path*/,
    TReqExists* /*request*/,
    TRspExists* /*response*/,
    const TCtxExistsPtr& context)
{
    context->AnnotateRequest();
    Reply(context, /*exists*/ false);
}

void TSupportsExists::ExistsSelf(
    TReqExists* /*request*/,
    TRspExists* /*response*/,
    const TCtxExistsPtr& context)
{
    context->AnnotateRequest();
    Reply(context, /*exists*/ true);
}

void TSupportsExists::ExistsRecursive(
    const TYPath& /*path*/,
    TReqExists* /*request*/,
    TRspExists* /*response*/,
    const TCtxExistsPtr& context)
{
    context->AnnotateRequest();
    Reply(context, /*exists*/ false);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TNodeProxy
    : public TNodeProxyBase
    , public TSupportsExists
    , public TSupportsGet
    , public TSupportsSet
    , public TSupportsRemove
    , public TSupportsList
{
public:
    TNodeProxy(
        IBootstrap* bootstrap,
        TSequoiaSessionPtr session,
        TSequoiaResolveResult resolveResult,
        std::vector<TResolvedPrerequisiteRevision> resolvedPrerequisiteRevisions)
        : TNodeProxyBase(bootstrap, std::move(session))
        , Id_(resolveResult.Id)
        , Path_(resolveResult.Path)
        , ParentId_(resolveResult.ParentId)
        , ResolveResult_(std::move(resolveResult))
        , ResolvedPrerequisiteRevisions_(std::move(resolvedPrerequisiteRevisions))
    {
        auto nodeType = TypeFromId(Id_);
        YT_VERIFY(
            ParentId_ ||
            nodeType == EObjectType::Scion ||
            nodeType == EObjectType::Link ||
            IsSnapshot());
        YT_VERIFY(!ResolveResult_.NodeAncestry.empty());
    }

protected:
    const TNodeId Id_;
    const TAbsolutePath Path_;
    // Can be null only if |Id_| is a scion, Cypress link or snapshot branch.
    const TNodeId ParentId_;
    const TSequoiaResolveResult ResolveResult_;
    const std::vector<TResolvedPrerequisiteRevision> ResolvedPrerequisiteRevisions_;

    TSuppressableAccessTrackingOptions AccessTrackingOptions_;
    TPermissionValidationResult PermissionValidationResult_;

    DECLARE_YPATH_SERVICE_METHOD(NYTree::NProto, MultisetAttributes);
    DECLARE_YPATH_SERVICE_METHOD(NObjectClient::NProto, GetBasicAttributes);
    DECLARE_YPATH_SERVICE_METHOD(NObjectClient::NProto, CheckPermission);
    DECLARE_YPATH_SERVICE_METHOD(NTableClient::NProto, Alter);
    DECLARE_YPATH_SERVICE_METHOD(NCypressClient::NProto, Create);
    DECLARE_YPATH_SERVICE_METHOD(NCypressClient::NProto, Copy);
    DECLARE_YPATH_SERVICE_METHOD(NCypressClient::NProto, Lock);
    DECLARE_YPATH_SERVICE_METHOD(NCypressClient::NProto, Unlock);
    DECLARE_YPATH_SERVICE_METHOD(NChunkClient::NProto, Fetch);
    DECLARE_YPATH_SERVICE_METHOD(NChunkClient::NProto, BeginUpload);
    DECLARE_YPATH_SERVICE_METHOD(NChunkClient::NProto, GetUploadParams);
    DECLARE_YPATH_SERVICE_METHOD(NChunkClient::NProto, EndUpload);
    DECLARE_YPATH_SERVICE_METHOD(NTableClient::NProto, GetMountInfo);
    DECLARE_YPATH_SERVICE_METHOD(NTableClient::NProto, ReshardAutomatic);

    DECLARE_YPATH_SERVICE_METHOD(NJournalClient::NProto, UpdateStatistics);
    DECLARE_YPATH_SERVICE_METHOD(NJournalClient::NProto, Seal);
    DECLARE_YPATH_SERVICE_METHOD(NJournalClient::NProto, Truncate);

    // Used for cross-cell copy.
    DECLARE_YPATH_SERVICE_METHOD(NCypressClient::NProto, LockCopyDestination);
    DECLARE_YPATH_SERVICE_METHOD(NCypressClient::NProto, LockCopySource);
    DECLARE_YPATH_SERVICE_METHOD(NCypressClient::NProto, CalculateInheritedAttributes);
    DECLARE_YPATH_SERVICE_METHOD(NCypressClient::NProto, AssembleTreeCopy);

    void BeforeInvoke(const ISequoiaServiceContextPtr& context) override
    {
        AccessTrackingOptions_ = {
            .SuppressAccessTracking = GetSuppressAccessTracking(context->RequestHeader()),
            .SuppressModificationTracking = GetSuppressModificationTracking(context->RequestHeader()),
            .SuppressExpirationTimeoutRenewal = GetSuppressExpirationTimeoutRenewal(context->RequestHeader()),
        };
    }

    bool IsSnapshot() const
    {
        return ResolveResult_.IsSnapshot();
    }

    void AnnotateBasicRequest(const ISequoiaServiceContextPtr& context)
    {
        context->AnnotateRequest(/*flush*/ false)
            .With("TargetObjectPath", Path_)
            .With("TargetObjectId", MakeVersionedNodeId(Id_))
            .WithFormat("Path", "%v%v", Path_, GetRequestTargetYPath(context->GetRequestHeader()));
    }

    bool DoInvoke(const ISequoiaServiceContextPtr& context) override
    {
        AnnotateBasicRequest(context);

        auto doInvoke = [&] (const IYPathServiceContextPtr& context) {
            DISPATCH_YPATH_SERVICE_METHOD(Exists);
            DISPATCH_YPATH_SERVICE_METHOD(Get);
            DISPATCH_YPATH_SERVICE_METHOD(Set);
            DISPATCH_YPATH_SERVICE_METHOD(Remove);
            DISPATCH_YPATH_SERVICE_METHOD(List);
            DISPATCH_YPATH_SERVICE_METHOD(MultisetAttributes);
            DISPATCH_YPATH_SERVICE_METHOD(GetBasicAttributes);
            DISPATCH_YPATH_SERVICE_METHOD(CheckPermission);
            DISPATCH_YPATH_SERVICE_METHOD(Fetch);
            DISPATCH_YPATH_SERVICE_METHOD(Create);
            DISPATCH_YPATH_SERVICE_METHOD(Copy);
            DISPATCH_YPATH_SERVICE_METHOD(Lock);
            DISPATCH_YPATH_SERVICE_METHOD(Unlock);
            DISPATCH_YPATH_SERVICE_METHOD(Alter);
            DISPATCH_YPATH_SERVICE_METHOD(LockCopyDestination);
            DISPATCH_YPATH_SERVICE_METHOD(LockCopySource);
            DISPATCH_YPATH_SERVICE_METHOD(CalculateInheritedAttributes);
            DISPATCH_YPATH_SERVICE_METHOD(AssembleTreeCopy);
            DISPATCH_YPATH_SERVICE_METHOD(BeginUpload);
            DISPATCH_YPATH_SERVICE_METHOD(GetUploadParams);
            DISPATCH_YPATH_SERVICE_METHOD(EndUpload);
            DISPATCH_YPATH_SERVICE_METHOD(GetMountInfo);
            DISPATCH_YPATH_SERVICE_METHOD(ReshardAutomatic);

            DISPATCH_YPATH_SERVICE_METHOD(UpdateStatistics);
            DISPATCH_YPATH_SERVICE_METHOD(Seal);
            DISPATCH_YPATH_SERVICE_METHOD(Truncate);

            return false;
        };

        auto result = doInvoke(context);

        YT_LOG_ACCESS_IF(
            (std::holds_alternative<TRequestExecutedPayload>(InvokeResult_) &&
             IsAccessLoggedMethod(context->GetMethod())),
            context,
            Id_,
            Path_.Underlying());

        return result;
    }

    TVersionedNodeId MakeVersionedNodeId(TNodeId id) const
    {
        return {id, SequoiaSession_->GetCurrentCypressTransactionId()};
    }

    void ValidatePermissionForThis(EPermission permission)
    {
        // TODO(danilalexeev): YT-25988. Maintain effective ACL for unreachable nodes.
        if (IsSnapshot() && std::ssize(ResolveResult_.NodeAncestry) == 1) {
            return;
        }

        PermissionValidationResult_ = ValidatePermissionForNode(
            SequoiaSession_,
            ResolveResult_.NodeAncestry,
            permission,
            Bootstrap_->GetUserDirectory());
    }

    void ValidatePermissionForParent(
        TNodeAncestry nodeAncestry,
        EPermission permission)
    {
        if (TypeFromId(nodeAncestry.Back().Id) == EObjectType::Scion) {
            return;
        }

        auto parentAncestry = TRange(nodeAncestry).Slice(0, std::ssize(nodeAncestry) - 1);

        if (parentAncestry.empty()) {
            YT_TLOG_ALERT("Missing parent for node during permission validation")
                .With("NodeId", MakeVersionedNodeId(Id_));
            THROW_ERROR_EXCEPTION(
                "Permission validation failed: missing parent for node %v",
                MakeVersionedNodeId(Id_));
        }

        ValidatePermissionForNode(
            SequoiaSession_,
            parentAncestry,
            permission,
            Bootstrap_->GetUserDirectory());
    }

    void ValidatePermissionForSubtree(
        TNodeAncestry nodeAncestry,
        const TSequoiaSession::TSubtree& nodeSubtree,
        EPermission permission,
        bool descendantsOnly = false)
    {
        // TODO(danilalexeev): YT-25988. Maintain effective ACL for unreachable nodes.
        if (IsSnapshot() && std::ssize(ResolveResult_.NodeAncestry) == 1) {
            return;
        }

        NCypressProxy::ValidatePermissionForSubtree(
            SequoiaSession_,
            nodeAncestry,
            nodeSubtree,
            permission,
            descendantsOnly,
            Bootstrap_->GetUserDirectory());
    }

    void ValidateCopyFromSourcePermissions(
        const TSequoiaResolveResult& sourceResolveResult,
        const TSequoiaSession::TSubtree& sourceSubtree,
        ENodeCloneMode mode)
    {
        THROW_ERROR_EXCEPTION_IF(sourceResolveResult.IsSnapshot() && mode == ENodeCloneMode::Move,
            "Move operation cannot be performed for a snapshot branch with ID %v",
            MakeVersionedNodeId(sourceResolveResult.Id));

        // TODO(danilalexeev): YT-25988. Maintain effective ACL for unreachable nodes.
        if (sourceResolveResult.IsSnapshot() && std::ssize(sourceResolveResult.NodeAncestry) == 1) {
            return;
        }

        ValidatePermissionForSubtree(
            sourceResolveResult.NodeAncestry,
            sourceSubtree,
            EPermission::FullRead);
        if (mode == ENodeCloneMode::Move) {
            ValidatePermissionForSubtree(
                sourceResolveResult.NodeAncestry,
                sourceSubtree,
                EPermission::Remove);
            ValidatePermissionForParent(
                sourceResolveResult.NodeAncestry,
                EPermission::Write | EPermission::ModifyChildren);
        }
    }

    void ValidateAddChildPermissions(bool replace, bool validateAdminister)
    {
        if (replace) {
            ValidatePermissionForParent(
                ResolveResult_.NodeAncestry,
                NYTree::EPermission::Write | NYTree::EPermission::ModifyChildren);
            if (validateAdminister) {
                ValidatePermissionForParent(
                    ResolveResult_.NodeAncestry,
                    NYTree::EPermission::Administer);
            }
        } else {
            ValidatePermissionForThis(NYTree::EPermission::Write | NYTree::EPermission::ModifyChildren);
            if (validateAdminister) {
                ValidatePermissionForThis(NYTree::EPermission::Administer);
            }
        }
    }

    NYson::TYsonString GetThisSerializedEffectiveAcl()
    {
        // TODO(danilalexeev): YT-25988. Maintain effective ACL for unreachable nodes.
        if (IsSnapshot() && std::ssize(ResolveResult_.NodeAncestry) == 1) {
            return UnreachableNodeSerializedAcl;
        }

        return NYson::ConvertToYsonString(ComputeEffectiveAclForNode(
            SequoiaSession_,
            ResolveResult_.NodeAncestry));
    }

    std::tuple<ESecurityAction, TMatchAceSubjectCallback, TIntermediateReadPermissionCheckResult>
    InitializeCompositeNodeReadValidation()
    {
        auto authenticatedUser = SequoiaSession_->GetCurrentAuthenticatedUser();
        auto fastAction = FastCheckPermission(authenticatedUser);

        auto matchAceSubjectCallback = CreateMatchAceSubjectCallback(
            authenticatedUser,
            Bootstrap_->GetUserDirectory());

        auto ancestryAcds = SequoiaSession_
            ->GetAcdFetcher()
            ->Fetch({ResolveResult_.NodeAncestry});

        TIntermediateReadPermissionCheckResult result;
        for (const auto* acd : ancestryAcds) {
            result = result.Put(*acd, matchAceSubjectCallback);
        }

        return {fastAction, std::move(matchAceSubjectCallback), result};
    }

    TObjectServiceProxy CreateReadProxyForObject(TObjectId id)
    {
        return TObjectServiceProxy::FromDirectMasterChannel(
            SequoiaSession_
                ->GetNativeAuthenticatedClient()
                ->GetMasterChannelOrThrow(EMasterChannelKind::Follower, CellTagFromId(id)));
    }

    void ValidateCreateOptions(const TReqCreate* request)
    {
        if (request->ignore_type_mismatch() && !request->ignore_existing()) {
            THROW_ERROR_EXCEPTION("Cannot specify \"ignore_type_mismatch\" without \"ignore_existing\"");
        }
        if (request->lock_existing() && !request->ignore_existing()) {
            THROW_ERROR_EXCEPTION("Cannot specify \"lock_existing\" without \"ignore_existing\"");
        }

        auto type = FromProto<EObjectType>(request->type());
        if (type == EObjectType::SequoiaMapNode) {
            THROW_ERROR_EXCEPTION("%Qlv is internal type and should not be used directly; use %Qlv instead",
                EObjectType::SequoiaMapNode,
                EObjectType::MapNode);
        }
    }

    void MaybeTouchCurrentNode(auto requestFactory, const auto& context)
    {
        // For mutable requests access tracking is conducted in transaction actions.
        YT_VERIFY(!IsRequestMutating(context->GetRequestHeader()));

        if (AccessTrackingOptions_.SuppressAccessTracking &&
            AccessTrackingOptions_.SuppressExpirationTimeoutRenewal)
        {
            return;
        }

        auto req = requestFactory(FromObjectId(Id_));
        SetTransactionId(req, SequoiaSession_->GetCurrentCypressTransactionId());
        SetAccessTrackingOptions(req, AccessTrackingOptions_);
        SetAllowResolveFromSequoiaObject(req, true);

        using TResponsePtr = TIntrusivePtr<typename std::decay_t<decltype(*req)>:: TTypedResponse>;

        YT_UNUSED_FUTURE(CreateReadProxyForObject(Id_)
            .Execute(std::move(req))
            .Apply(BIND([id = Id_] (const TErrorOr<TResponsePtr>& rspOrError) {
                if (!rspOrError.IsOK()) {
                    YT_TLOG_ERROR("Node touch failed")
                        .With("NodeId", id)
                        .With(rspOrError);
                }
            })));
    }

    void ValidateEmptyUnresolvedSuffix(
        TYPathBuf unresolvedSuffix,
        std::optional<TStringBuf> methodUnsupportedForAttributes = std::nullopt)
    {
        return ValidateEmptyUnresolvedSuffix(Path_, unresolvedSuffix, methodUnsupportedForAttributes);
    }

    void ValidateEmptyUnresolvedSuffix(
        TAbsolutePathBuf path,
        TYPathBuf unresolvedSuffix,
        std::optional<TStringBuf> methodUnsupportedForAttributes)
    {
        auto [parts, tokenizer] = ParseUnresolvedSuffix(unresolvedSuffix, /*partLimit*/ 1);
        if (!parts.empty()) {
            ThrowNoSuchChild(path, parts.front());
        }
        if (tokenizer.GetType() != NYPath::ETokenType::EndOfStream) {
            if (methodUnsupportedForAttributes && tokenizer.GetType() == NYPath::ETokenType::At) {
                ThrowMethodNotSupportedForAttributes(*methodUnsupportedForAttributes);
            }
            tokenizer.Expect(NYPath::ETokenType::Literal);
        }
    }

    std::vector<std::string> ParseUnresolvedSuffixOnNodeCreation(
        TYPathBuf unresolvedSuffix,
        bool recursive,
        TStringBuf method)
    {
        auto [parts, tokenizer] = ParseUnresolvedSuffix(
            unresolvedSuffix,
            /*partLimit*/ recursive ? std::nullopt : std::optional(1));
        if (tokenizer.GetType() != NYPath::ETokenType::EndOfStream) {
            if (!recursive && !parts.empty()) {
                ThrowNoSuchChild(Path_, parts.front());
            }
            if (tokenizer.GetType() == NYPath::ETokenType::At) {
                ThrowMethodNotSupportedForAttributes(method);
            }
            // Actually there is no chance for literal to be the next token in
            // unparsed suffix.
            // 1. in case of recursive node creation _all_ literals are parsed
            //    so the next token cannot be literal;
            // 2. if request is not recursive:
            //    2.1. exactly one literal was parsed. Since unparsed suffix is
            //         not empty "no such child" is already throwed;
            //    2.2. no literal was parsed.
            // Therefore, tokenizer.Expect() is used here to just throw the
            // error about unexpected token.
            tokenizer.Expect(NYPath::ETokenType::Literal);

            // Should never happen.
            tokenizer.ThrowUnexpected();
        }
        return std::move(parts);
    }

    static std::string ParseFirstPart(TYPathBuf unresolvedSuffix)
    {
        NYPath::TTokenizer tokenizer(unresolvedSuffix);
        tokenizer.Advance();
        tokenizer.Expect(NYPath::ETokenType::Literal);
        return tokenizer.GetLiteralValue();
    }

    TCellTag RemoveRootstock()
    {
        YT_VERIFY(TypeFromId(Id_) == EObjectType::Scion);

        if (SequoiaSession_->GetCurrentCypressTransactionId()) {
            THROW_ERROR_EXCEPTION("Rootstock cannot be removed under transaction")
                .With("scion_id", Id_)
                .With("cypress_transaction_id", SequoiaSession_->GetCurrentCypressTransactionId());
        }

        // Scion removal causes rootstock removal.
        // Since rootstock's parent _always_ lives at the same cell as rootstock
        // `DetachChild()` isn't needed.

        auto reqGet = TYPathProxy::Get(FromObjectId(Id_) + "/@rootstock_id");
        SetAllowResolveFromSequoiaObject(reqGet, true);
        auto rspGet = WaitFor(CreateReadProxyForObject(Id_).Execute(reqGet))
            .ValueOrThrow();
        auto rootstockId = ConvertTo<TNodeId>(NYson::TYsonString(rspGet->value()));

        return SequoiaSession_->RemoveRootstock(rootstockId);
    }

    struct TSubtreeReplacementResult
    {
        //! The target node (or subtree) will be a child of this node.
        TNodeId TargetParentId;
        //! This node is used to determine Sequoia tx coordinator.
        /*!
         *  NB: It's not the same as |TargetParentId|. Let's consider recursive
         *  creation "create map_node //a/b/c --recursive" where "//a" is
         *  already exists. In this case //a is attachment point and //a/b is
         *  target's parent.
         */
        TNodeId AttachmentPointNodeId;
        //! The name of target node (or subtree root) to create.
        std::string TargetNodeKey;
    };

    //! Replaces subtree with (maybe empty) chain of map-nodes and shared-locks
    //! attachment point's row in "node_id_to_path" table.
    //! Optional out parameter #removedNodes is used to report removed subtree.
    /*!
     *  On node creation or subtree copying we have to do the similar actions.
     *  For example, let's look at node creation:
     *  "create //a/b/c --force --recursive".
     *
     *  There are 2 major cases:
     *    1. some ancestor of target node exists but parent does not;
     *    2. target node exists (may be with its own subtree).
     *
     *  In the first case we need to create a chain of map nodes:
     *    //a/b - exists;
     *    //a/b/c/d/e - creating;
     *    /c/d - map-node chain which is created in this function.
     *    /a/b should be locked.
     *
     *  In the second case we need to remove current node and its subtree.
     *    Existed: //a/b, //a/b/c, //a/b/d
     *    Being created: //a/b
     *    //a/b, //a/b/c and //a/b/d have to be removed.
     *    //a should be locked.
     */
    TSubtreeReplacementResult ReplaceSubtreeWithMapNodeChain(
        TRange<std::string> unresolvedSuffixTokens,
        const IAttributeDictionary* targetInheritedAttributes,
        bool force,
        std::vector<TCypressNodeDescriptor>* removedNodes = nullptr)
    {
        // Inplace.
        if (unresolvedSuffixTokens.Empty()) {
            YT_VERIFY(force);

            auto subtreeToRemove = SequoiaSession_->FetchSubtree(Path_);

            ValidatePermissionForSubtree(
                ResolveResult_.NodeAncestry,
                subtreeToRemove,
                EPermission::Remove);

            // Acquires shared lock on row in Sequoia table.
            SequoiaSession_->DetachAndRemoveSubtree(
                subtreeToRemove,
                ParentId_,
                /*detachInLatePrepare*/ true);

            if (removedNodes) {
                *removedNodes = std::move(subtreeToRemove.Nodes);
            }

            return {
                .TargetParentId = ParentId_,
                .AttachmentPointNodeId = ParentId_,
                .TargetNodeKey = Path_.GetBaseName(),
            };
        }

        if (!IsSequoiaCompositeNodeType(TypeFromId(Id_))) {
            ThrowCannotHaveChildren(Path_);
        }

        return {
            // NB: |TargetParentId| is locked in CreateMapNodeChain().
            .TargetParentId = SequoiaSession_->CreateMapNodeChain(
                Path_,
                Id_,
                targetInheritedAttributes,
                unresolvedSuffixTokens.Slice(0, unresolvedSuffixTokens.Size() - 1),
                /*options*/ {}),
            .AttachmentPointNodeId = Id_,
            .TargetNodeKey = unresolvedSuffixTokens.Back(),
        };
    }

    void GetSelf(TReqGet* request, TRspGet* response, const TCtxGetPtr& context) override
    {
        auto attributeFilter = request->has_attributes()
            ? FromProto<TAttributeFilter>(request->attributes())
            : TAttributeFilter();

        context->AnnotateRequest()
            .With("AttributeFilter", attributeFilter);

        ValidatePermissionForThis(EPermission::Read);

        if (!HasSpecialAttributes(attributeFilter)) {
            AbortSequoiaSessionForLaterForwardingToMaster();
            return;
        }

        auto node = WaitFor(FetchValueForNode(
            SequoiaSession_,
            attributeFilter,
            Id_,
            ResolveResult_.NodeAncestry))
            .ValueOrThrow();

        auto value = SyncYPathGet(node, "", attributeFilter);
        response->set_value(ToProto(value));

        MaybeTouchCurrentNode(TYPathProxy::Get, context);
        // Should not throw after this point.

        context->Reply();
    }

    void SetSelf(TReqSet* request, TRspSet* /*response*/, const TCtxSetPtr& context) override
    {
        auto force = request->force();

        context->AnnotateRequest()
            .With("Recursive", request->recursive())
            .With("Force", force);

        ValidatePermissionForThis(EPermission::Write);

        SequoiaSession_->SetNode(Id_, NYson::TYsonString(request->value()), AccessTrackingOptions_);

        FinishSequoiaSessionAndReply(context, CellIdFromObjectId(Id_), /*commitSession*/ true);
    }

    void RemoveSelf(
        TReqRemove* request,
        TRspRemove* /*response*/,
        const TCtxRemovePtr& context) override
    {
        auto recursive = request->recursive();
        auto force = request->force();

        context->AnnotateRequest()
            .With("Recursive", recursive)
            .With("Force", force);

        if (IsSnapshot()) {
            THROW_ERROR_EXCEPTION("Cannot remove snapshot-locked node %v", Id_)
                .With("node_id", Id_)
                .With("cypress_transaction_id", SequoiaSession_->GetCurrentCypressTransactionId());
        }

        ValidatePermissionForParent(
            ResolveResult_.NodeAncestry,
            EPermission::Write | EPermission::ModifyChildren);

        TCellTag subtreeRootCell;
        if (TypeFromId(Id_) == EObjectType::Scion) {
            subtreeRootCell = RemoveRootstock();
        } else {
            YT_VERIFY(ParentId_);
            subtreeRootCell = CellTagFromId(ParentId_);
        }

        if (recursive) {
            auto subtree = SequoiaSession_->FetchSubtree(Path_);
            // Subtree must consist of at least its root.
            YT_VERIFY(!subtree.Nodes.empty());

            ValidatePermissionForSubtree(
                ResolveResult_.NodeAncestry,
                subtree,
                EPermission::Remove);

            SequoiaSession_->DetachAndRemoveSubtree(
                subtree,
                ParentId_,
                /*detachInLatePrepare*/ true);
        } else if (IsSequoiaCompositeNodeType(TypeFromId(Id_)) && !SequoiaSession_->IsMapNodeEmpty(Id_)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::CannotRemoveNonemptyCompositeNode,
                "Cannot remove non-empty composite node");
        } else {
            ValidatePermissionForThis(EPermission::Remove);
            SequoiaSession_->DetachAndRemoveSingleNode(Id_, Path_, ParentId_);
        }

        // Detaching child for subtree root should be done in late prepare.
        FinishSequoiaSessionAndReply(context, CellIdFromCellTag(subtreeRootCell), /*commitSession*/ true);

        YT_LOG_ACCESS_IF(
            GetCausedByNodeExpiration(context->RequestHeader()),
            context,
            Id_,
            Path_.Underlying(),
            {},
            "TtlRemove");
    }

    void ExistsSelf(
        TReqExists* /*request*/,
        TRspExists* /*response*/,
        const TCtxExistsPtr& context) override
    {
        context->AnnotateRequest();
        // Permission validation is intentionally skipped here.
        AbortSequoiaSessionForLaterForwardingToMaster();
    }

    void ExistsAttribute(
        const TYPath& path,
        TReqExists* /*request*/,
        TRspExists* response,
        const TCtxExistsPtr& context) override
    {
        context->AnnotateRequest();

        ValidatePermissionForThis(EPermission::Read);

        TAttributeFilter attributeFilter;

        NYPath::TTokenizer tokenizer(path);
        if (tokenizer.Advance() != NYPath::ETokenType::EndOfStream) {
            tokenizer.Expect(NYPath::ETokenType::Literal);
            attributeFilter = TAttributeFilter({tokenizer.GetLiteralValue()});
        }

        if (tokenizer.GetType() != NYPath::ETokenType::Literal ||
            !HasSpecialAttributes(attributeFilter))
        {
            AbortSequoiaSessionForLaterForwardingToMaster();
            return;
        }

        auto attributes = WaitFor(FetchAttributesForNode(
            SequoiaSession_,
            attributeFilter,
            Id_,
            ResolveResult_.NodeAncestry))
            .ValueOrThrow();

        auto key = tokenizer.GetLiteralValue();
        tokenizer.Advance();

        auto exists = false;
        try {
            exists = SyncYPathExists(
                attributes->Get<INodePtr>(key),
                TYPath(tokenizer.GetInput()));
        } catch (const std::exception&) {
            exists = false;
        }

        response->set_value(exists);

        context->AnnotateResponse()
            .With("Result", exists);

        AccessTrackingOptions_.SuppressAccessTracking = true;

        MaybeTouchCurrentNode(TYPathProxy::Exists, context);
        // Should not throw after this point.

        context->Reply();
    }

    void GetAttribute(
        const TYPath& path,
        TReqGet* request,
        TRspGet* response,
        const TCtxGetPtr& context) override
    {
        auto attributeFilter = request->has_attributes()
            ? FromProto<TAttributeFilter>(request->attributes())
            : TAttributeFilter();

        context->AnnotateRequest()
            .With("AttributeFilter", attributeFilter);

        ValidatePermissionForThis(EPermission::Read);

        NYPath::TTokenizer tokenizer(path);
        if (tokenizer.Advance() != NYPath::ETokenType::EndOfStream) {
            tokenizer.Expect(NYPath::ETokenType::Literal);
            attributeFilter = TAttributeFilter({tokenizer.GetLiteralValue()});
        }

        if (!HasSpecialAttributes(attributeFilter)) {
            AbortSequoiaSessionForLaterForwardingToMaster({
                .HasRowLevelAce = PermissionValidationResult_.HasRowLevelAce,
            });
            return;
        }

        auto attributesFuture = FetchAttributesForNode(
            SequoiaSession_,
            attributeFilter,
            Id_,
            ResolveResult_.NodeAncestry)
            .AsUnique();

        auto attributes = WaitFor(attributesFuture)
            .ValueOrThrow();

        TYsonString result;
        if (tokenizer.GetType() == NYPath::ETokenType::Literal) {
            // Attribute is requested by path, and request was not forwarded to master.
            // This means the key is a special attribute.
            auto key = tokenizer.GetLiteralValue();

            if (!attributes->Contains(key)) {
                ThrowNoSuchAttribute(key);
            }

            if (tokenizer.Advance() == NYPath::ETokenType::EndOfStream) {
                result = attributes->GetYson(key);
            } else {
                result = SyncYPathGet(
                    attributes->Get<INodePtr>(key),
                    TYPath(tokenizer.GetInput()),
                    TAttributeFilter());
            }
        } else {
            TAsyncYsonWriter writer;
            writer.OnBeginMap();
            WriteAttributeDictionaryFragment(&writer, *attributes, attributeFilter, /*stable*/ true);
            writer.OnEndMap();
            result = WaitForFast(writer.Finish())
                .ValueOrThrow();
        }

        response->set_value(ToProto(result));

        AccessTrackingOptions_.SuppressAccessTracking = true;

        MaybeTouchCurrentNode(TYPathProxy::Get, context);
        // Should not throw after this point.

        context->Reply();
    }

    void SetAttribute(
        const TYPath& path,
        TReqSet* request,
        TRspSet* /*response*/,
        const TCtxSetPtr& context) override
    {
        auto force = request->force();

        context->AnnotateRequest()
            .With("Recursive", request->recursive())
            .With("Force", force);

        // Permission validation is handled by master.
        SequoiaSession_->SetNodeAttribute(
            Id_,
            TYPathBuf("/@" + path),
            TYsonString(request->value()),
            force,
            GetThisSerializedEffectiveAcl(),
            AccessTrackingOptions_);

        FinishSequoiaSessionAndReply(context, CellIdFromObjectId(Id_), /*commitSession*/ true);
    }

    void RemoveAttribute(
        const TYPath& path,
        TReqRemove* request,
        TRspRemove* /*response*/,
        const TCtxRemovePtr& context) override
    {
        auto force = request->force();

        context->AnnotateRequest()
            .With("Recursive", request->recursive())
            .With("Force", force);

        // Permission validation is handled by master.
        SequoiaSession_->RemoveNodeAttribute(
            Id_,
            TYPathBuf("/@" + path),
            force,
            GetThisSerializedEffectiveAcl());

        FinishSequoiaSessionAndReply(context, CellIdFromObjectId(Id_), /*commitSession*/ true);
    }

    void ListAttribute(
        const TYPath& path,
        TReqList* request,
        TRspList* response,
        const TCtxListPtr& context) override
    {
        auto attributeFilter = request->has_attributes()
            ? FromProto<TAttributeFilter>(request->attributes())
            : TAttributeFilter();

        context->AnnotateRequest()
            .With("AttributeFilter", attributeFilter);

        ValidatePermissionForThis(EPermission::Read);

        NYPath::TTokenizer tokenizer(path);
        if (tokenizer.Advance() != NYPath::ETokenType::EndOfStream) {
            tokenizer.Expect(NYPath::ETokenType::Literal);
            attributeFilter = TAttributeFilter({tokenizer.GetLiteralValue()});
        }

        if (tokenizer.GetType() != NYPath::ETokenType::Literal ||
            !HasSpecialAttributes(attributeFilter))
        {
            AbortSequoiaSessionForLaterForwardingToMaster();
            return;
        }

        auto attributes = WaitFor(FetchAttributesForNode(
            SequoiaSession_,
            attributeFilter,
            Id_,
            ResolveResult_.NodeAncestry))
            .ValueOrThrow();

        auto key = tokenizer.GetLiteralValue();
        tokenizer.Advance();

        if (!attributes->Contains(key)) {
            ThrowNoSuchAttribute(key);
        }

        auto listedKeys = SyncYPathList(
            attributes->Get<INodePtr>(key),
            TYPath(tokenizer.GetInput()));

        TStringStream stream;
        auto writer = TBufferedBinaryYsonWriter(&stream);
        writer.OnBeginList();
        for (const auto& listedKey : listedKeys) {
            writer.OnListItem();
            writer.OnStringScalar(listedKey);
        }
        writer.OnEndList();
        writer.Flush();

        response->set_value(stream.Str());

        AccessTrackingOptions_.SuppressAccessTracking = true;

        MaybeTouchCurrentNode(TYPathProxy::Exists, context);
        // Should not throw after this point.

        context->Reply();
    }

    TRange<TCypressNodeDescriptor> GetNodeAncestry(bool replace) const
    {
        if (!replace) {
            return ResolveResult_.NodeAncestry;
        }
        auto nodeAncestry = TRange(ResolveResult_.NodeAncestry);
        THROW_ERROR_EXCEPTION_IF(
            nodeAncestry.size() == 1,
            "Missing parent for the node to be replaced");
        return nodeAncestry.Slice(0, nodeAncestry.size() - 1);
    }
};

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, MultisetAttributes)
{
    auto force = request->force();

    context->AnnotateRequest()
        .With("KeyCount", request->subrequests_size())
        .With("Force", force);

    auto targetPath = TYPath(GetRequestTargetYPath(context->GetRequestHeader()));
    NYPath::TTokenizer tokenizer(targetPath);
    tokenizer.Advance();
    tokenizer.Skip(NYPath::ETokenType::Ampersand);

    auto validateTokenType = [&] (NYPath::ETokenType type) {
        if (tokenizer.GetType() != type) {
            THROW_ERROR_EXCEPTION(
                "Expected %Qlv in YPath but found %v; please note that "
                "target path for MultisetAttributes method should look like "
                "<path-to-node>/@<optional-attribute-prefix>",
                type,
                MakeFormatterWrapper([&] (TStringBuilderBase* builder) {
                    if (tokenizer.GetType() == NYPath::ETokenType::EndOfStream) {
                        builder->AppendString("end-of-string");
                    } else {
                        builder->AppendFormat("%Qlv token %Qv", tokenizer.GetType(), tokenizer.GetToken());
                    }
                }));
        }
    };

    validateTokenType(NYPath::ETokenType::Slash);

    if (tokenizer.Advance() == NYPath::ETokenType::Literal) {
        ThrowNoSuchChild(Path_, tokenizer.GetLiteralValue());
    }

   validateTokenType(NYPath::ETokenType::At);

    auto subrequests = FromProto<std::vector<TMultisetAttributesSubrequest>>(request->subrequests());

    // Permission validation is handled by master.
    SequoiaSession_->MultisetNodeAttributes(
        Id_,
        targetPath,
        subrequests,
        force,
        GetThisSerializedEffectiveAcl(),
        AccessTrackingOptions_);

    FinishSequoiaSessionAndReply(context, CellIdFromObjectId(Id_), /*commitSession*/ true);
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, GetBasicAttributes)
{
    auto permission = YT_OPTIONAL_FROM_PROTO(*request, permission, EPermission);

    context->AnnotateRequest()
        .With("Permission", permission);

    ValidateEmptyUnresolvedSuffix(GetRequestTargetYPath(context->GetRequestHeader()));

    // Permission validation is handled by master.
    AbortSequoiaSessionForLaterForwardingToMaster({
        .EffectiveAcl = GetThisSerializedEffectiveAcl(),
    });
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, CheckPermission)
{
    const auto& userName = request->user();
    auto permission = FromProto<EPermission>(request->permission());
    auto columns = request->has_columns()
        ? std::optional(FromProto<std::vector<std::string>>(request->columns().items()))
        : std::nullopt;
    auto vital = YT_OPTIONAL_FROM_PROTO(*request, vital, bool);
    bool ignoreSafeMode = request->ignore_safe_mode();

    context->AnnotateRequest()
        .With("User", userName)
        .With("Permission", permission)
        .With("Columns", columns)
        .With("Vital", vital)
        .With("IgnoreSafeMode", ignoreSafeMode);

    auto [parts, tokenizer] = ParseUnresolvedSuffix(
        GetRequestTargetYPath(context->GetRequestHeader()),
        /*partLimit*/ 1);
    if (!parts.empty()) {
        ThrowNoSuchChild(Path_, parts.front());
    }
    if (tokenizer.GetType() != NYPath::ETokenType::EndOfStream) {
        tokenizer.Expect(NYPath::ETokenType::Literal);
    }

    AbortSequoiaSessionForLaterForwardingToMaster({
        .EffectiveAcl = GetThisSerializedEffectiveAcl(),
    });
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, Fetch)
{
    context->AnnotateRequest();

    ValidateEmptyUnresolvedSuffix(GetRequestTargetYPath(context->GetRequestHeader()));

    AbortSequoiaSessionForLaterForwardingToMaster();
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, BeginUpload)
{
    context->AnnotateRequest();

    ValidateEmptyUnresolvedSuffix(GetRequestTargetYPath(context->GetRequestHeader()));

    AbortSequoiaSessionForLaterForwardingToMaster();
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, GetUploadParams)
{
    context->AnnotateRequest();

    ValidateEmptyUnresolvedSuffix(GetRequestTargetYPath(context->GetRequestHeader()));

    AbortSequoiaSessionForLaterForwardingToMaster();
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, EndUpload)
{
    context->AnnotateRequest();

    ValidateEmptyUnresolvedSuffix(GetRequestTargetYPath(context->GetRequestHeader()));

    AbortSequoiaSessionForLaterForwardingToMaster();
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, GetMountInfo)
{
    context->AnnotateRequest();

    ValidateEmptyUnresolvedSuffix(GetRequestTargetYPath(context->GetRequestHeader()));

    AbortSequoiaSessionForLaterForwardingToMaster();
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, ReshardAutomatic)
{
    context->AnnotateRequest()
        .With("TargetObjectId", Id_);

    ValidateEmptyUnresolvedSuffix(GetRequestTargetYPath(context->GetRequestHeader()));

    AbortSequoiaSessionForLaterForwardingToMaster();
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, UpdateStatistics)
{
    context->AnnotateRequest()
        .With("TargetObjectId", Id_);

    ValidateEmptyUnresolvedSuffix(GetRequestTargetYPath(context->GetRequestHeader()));

    AbortSequoiaSessionForLaterForwardingToMaster();
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, Seal)
{
    context->AnnotateRequest()
        .With("TargetObjectId", Id_);

    ValidateEmptyUnresolvedSuffix(GetRequestTargetYPath(context->GetRequestHeader()));

    AbortSequoiaSessionForLaterForwardingToMaster();
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, Truncate)
{
    context->AnnotateRequest()
        .With("TargetObjectId", Id_);

    ValidateEmptyUnresolvedSuffix(GetRequestTargetYPath(context->GetRequestHeader()));

    AbortSequoiaSessionForLaterForwardingToMaster();
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, Create)
{
    auto unresolvedSuffix = GetRequestTargetYPath(context->GetRequestHeader());
    auto type = FromProto<EObjectType>(request->type());
    auto ignoreExisting = request->ignore_existing();
    auto lockExisting = request->lock_existing();
    auto recursive = request->recursive();
    auto force = request->force();
    auto ignoreTypeMismatch = request->ignore_type_mismatch();
    auto hintId = FromProto<TNodeId>(request->hint_id());

    context->AnnotateRequest()
        .With("TargetNodeId", Id_)
        .With("UnresolvedSuffix", unresolvedSuffix)
        .With("Type", type)
        .With("IgnoreExisting", ignoreExisting)
        .With("LockExisting", lockExisting)
        .With("Recursive", recursive)
        .With("Force", force)
        .With("IgnoreTypeMismatch", ignoreTypeMismatch)
        .With("HintId", hintId)
        .With("TransactionId", SequoiaSession_->GetCurrentCypressTransactionId());

    ValidateCreateOptions(request);

    // This alert can be safely removed since hintId is not used in this function.
    YT_TLOG_ALERT_IF(hintId, "Hint ID was received on Cypress proxy")
        .With("HintId", hintId);

    if (type == EObjectType::MapNode) {
        type = EObjectType::SequoiaMapNode;
    }

    auto explicitAttributes = request->has_node_attributes()
        ? NYTree::FromProto(request->node_attributes())
        : CreateEphemeralAttributes();

    std::optional<TYPath> linkTargetPath;
    if (type == EObjectType::Link) {
        auto targetPath = ValidateAndMakeYPath(
            explicitAttributes->Get<TRawYPath>(EInternedAttributeKey::TargetPath.Unintern()));
        linkTargetPath = targetPath;
        ValidateLinkNodeCreation(
            SequoiaSession_,
            std::move(targetPath),
            ResolveResult_);
        type = EObjectType::SequoiaLink;
    }

    if (ignoreExisting && force) {
        THROW_ERROR_EXCEPTION("Cannot specify both \"ignore_existing\" and \"force\" options simultaneously");
    }

    if (!IsSupportedSequoiaType(type)) {
        THROW_ERROR_EXCEPTION("Creation of %Qlv is not supported in Sequoia yet",
            type);
    }

    auto unresolvedSuffixTokens = ParseUnresolvedSuffixOnNodeCreation(
        unresolvedSuffix,
        recursive,
        context->GetMethod());
    auto replace = unresolvedSuffixTokens.empty();
    if (replace && !force) {
        if (!ignoreExisting) {
            ThrowAlreadyExists(Path_);
        }

        // Node already exists but we still have to check its type.

        // Existing Scion instead of SequoiaMapNode is OK when ignore_existing is set.
        auto thisType = TypeFromId(Id_);
        auto compatibleTypes =
            type == EObjectType::SequoiaMapNode && thisType == EObjectType::Scion;
        if (!ignoreTypeMismatch && thisType != type && !compatibleTypes) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::AlreadyExists,
                "%v already exists and has type %Qlv while node of %Qlv type is about to be created",
                Path_,
                thisType,
                type);
        }

        ToProto(response->mutable_node_id(), Id_);
        response->set_cell_tag(ToProto(CellTagFromId(Id_)));

        context->AnnotateResponse()
            .With("ExistingNodeId", Id_);

        if (lockExisting) {
            SequoiaSession_->LockNodeImplicitly(
                Id_,
                ELockMode::Exclusive,
                /*childKey*/ std::nullopt,
                /*attributeKey*/ std::nullopt);
        }

        FinishSequoiaSessionAndReply(context, CellIdFromObjectId(Id_), lockExisting);

        YT_LOG_ACCESS_IF(
            IsAccessLoggedType(thisType),
            context,
            Id_,
            Path_.Underlying(),
            {{"existing", "true"}});
        return;
    }

    ValidateAddChildPermissions(
        replace,
        NObjectServer::IsAdministerValidationNeeded(explicitAttributes.Get()));

    auto nodeAncestry = GetNodeAncestry(replace);
    auto inheritedAttributes = NCypressProxy::CalculateInheritedAttributes(
        nodeAncestry,
        SequoiaSession_->FetchInheritableAttributes(
            nodeAncestry,
            /*duringCopy*/ false));
    // Master routes an explicit account through the node factory: intermediates get it
    // too. The target node gets it from the explicit attributes.
    auto chainInheritedAttributes = inheritedAttributes;
    if (auto account = explicitAttributes->Find<std::string>(EInternedAttributeKey::Account.Unintern())) {
        auto attributes = inheritedAttributes->Clone();
        attributes->Set(EInternedAttributeKey::Account.Unintern(), *account);
        chainInheritedAttributes = std::move(attributes);
    }

    auto [targetParentNodeId, attachmentPointNodeId, targetKey] = ReplaceSubtreeWithMapNodeChain(
        unresolvedSuffixTokens,
        chainInheritedAttributes.Get(),
        force);
    auto targetNodePath = JoinNestedNodesToPath(Path_, unresolvedSuffixTokens);

    auto createdNodeId = SequoiaSession_->CreateNode(
        type,
        targetNodePath,
        explicitAttributes.Get(),
        inheritedAttributes.Get(),
        targetParentNodeId,
        /*options*/ {});

    ToProto(response->mutable_node_id(), createdNodeId);
    response->set_cell_tag(ToProto(CellTagFromId(createdNodeId)));

    auto accountName = inheritedAttributes->Get<std::string>(EInternedAttributeKey::Account.Unintern());
    context->AnnotateResponse()
        .With("NodeId", createdNodeId)
        .With("CellTag", CellTagFromId(createdNodeId))
        .With("Account", accountName);

    FinishSequoiaSessionAndReply(context, CellIdFromObjectId(attachmentPointNodeId), /*commitSession*/ true);

    if (linkTargetPath) {
        YT_LOG_ACCESS(
            context,
            createdNodeId,
            Path_.Underlying(),
            {{"destination_path", *linkTargetPath}},
            "Link");
    } else {
        YT_LOG_ACCESS_IF(
            IsAccessLoggedType(type),
            context,
            createdNodeId,
            Path_.Underlying());
    }
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, Copy)
{
    const auto& ypathExt = context->RequestHeader().GetExtension(NYTree::NProto::TYPathHeaderExt::ypath_header_ext);
    if (ypathExt.additional_paths_size() != 1) {
        THROW_ERROR_EXCEPTION("Invalid number of additional paths");
    }

    auto originalSourcePath = ValidateAndMakeYPath(TRawYPath(ypathExt.additional_paths(0)));
    auto options = FromProto<TCopyOptions>(*request);

    // These are handled on cypress proxy and are not needed on master.
    auto force = request->force();
    auto ignoreExisting = request->ignore_existing();
    auto recursive = request->recursive();

    // This one is unimplemented yet.
    auto lockExisting = request->lock_existing();

    context->AnnotateRequest()
        .With("TransactionId", SequoiaSession_->GetCurrentCypressTransactionId())
        .With("PreserveAccount", options.PreserveAccount)
        .With("PreserveCreationTime", options.PreserveCreationTime)
        .With("PreserveModificationTime", options.PreserveModificationTime)
        .With("PreserveExpirationTime", options.PreserveExpirationTime)
        .With("PreserveExpirationTimeout", options.PreserveExpirationTimeout)
        .With("PreserveOwner", options.PreserveOwner)
        .With("PreserveAcl", options.PreserveAcl)
        .With("Recursive", recursive)
        .With("IgnoreExisting", ignoreExisting)
        .With("LockExisting", lockExisting)
        .With("Force", force)
        .With("PessimisticQuotaCheck", options.PessimisticQuotaCheck)
        .With("Mode", options.Mode)
        .With("OriginalSourcePath", originalSourcePath);

    if (!ignoreExisting && lockExisting) {
        THROW_ERROR_EXCEPTION("Cannot specify \"lock_existing\" without \"ignore_existing\"");
    }

    if (ignoreExisting && force) {
        THROW_ERROR_EXCEPTION("Cannot specify both \"ignore_existing\" and \"force\" options simultaneously");
    }

    if (ignoreExisting && options.Mode == ENodeCloneMode::Move) {
        // This practically never happens. Maybe consider adding YT_VERIFY here.
        THROW_ERROR_EXCEPTION("Cannot specify \"ignore_existing\" for move operation");
    }

    Visit(GetRootDesignator(originalSourcePath).first,
        [&] (TObjectId objectId) {
            if (auto type = TypeFromId(objectId); !IsVersionedType(type)) {
                THROW_ERROR_EXCEPTION("Path %v points to a nonversioned %Qlv object instead of a node",
                    originalSourcePath,
                    type);
            }
        },
        [] (TSlashRootDesignatorTag) {});

    auto sourceResolveResult = ResolvePath(
        SequoiaSession_,
        originalSourcePath,
        /*pathIsAdditional*/ true,
        context->GetService(),
        "Copy");

    const auto* resolvedSource = std::get_if<TSequoiaResolveResult>(&sourceResolveResult);
    THROW_ERROR_EXCEPTION_IF(!resolvedSource,
        NObjectClient::EErrorCode::CrossCellAdditionalPath,
        "Request involves Sequoia path %v and Cypress additional path %v",
        ypathExt.original_target_path(),
        originalSourcePath);

    // TODO(h0pless): This might not be the best solution in a long run, but it'll work for now.
    // Clarification: we need to convert scion into Sequoia map node, currently we can't do that.
    if (TypeFromId(resolvedSource->Id) == EObjectType::Scion) {
        THROW_ERROR_EXCEPTION("Scion cannot be cloned");
    }

    // Rewriting in case there were links in the original source path.
    // NB: Snapshot locks should be resolved by id, not by their path.
    const auto& sourceRootPath = resolvedSource->Path;
    ValidateEmptyUnresolvedSuffix(
        resolvedSource->UnresolvedSuffix,
        /*methodUnsupportedForAttributes*/ context->GetMethod());

    // NB: From now on, all links are resolved and no path contains links
    // so we can just compare paths here.
    if (Path_ == sourceRootPath) {
        THROW_ERROR_EXCEPTION("Cannot copy or move a node to itself");
    }
    if (IsAncestorPath(sourceRootPath, Path_)) {
        THROW_ERROR_EXCEPTION("Cannot copy or move a node to its descendant");
    }

    // Validate there are no duplicate or missing destination nodes.
    auto unresolvedDestinationSuffix = GetRequestTargetYPath(context->GetRequestHeader());
    auto destinationSuffixDirectoryTokens = ParseUnresolvedSuffixOnNodeCreation(
        unresolvedDestinationSuffix,
        recursive,
        context->GetMethod());
    auto replace = destinationSuffixDirectoryTokens.empty();
    if (replace && !force) {
        if (!ignoreExisting) {
            ThrowAlreadyExists(Path_);
        }

        if (lockExisting) {
            SequoiaSession_->LockNodeImplicitly(
                Id_,
                ELockMode::Exclusive,
                /*childKey*/ std::nullopt,
                /*attributeKey*/ std::nullopt);
        }

        ToProto(response->mutable_node_id(), Id_);

        context->AnnotateResponse()
            .With("ExistingNodeId", Id_);

        // TODO(danilalexeev): Lock the source node's row in Sequoia tables to ensure correct access tracking.
        FinishSequoiaSessionAndReply(context, CellIdFromObjectId(Id_), lockExisting);

        YT_LOG_ACCESS(
            context,
            resolvedSource->Id,
            sourceRootPath.Underlying(),
            {{"destination_id", ToString(Id_)},
             {"destination_path", Path_.Underlying()}},
            options.Mode == ENodeCloneMode::Move ? "Move" : "Copy");
        return;
    }

    ValidateAddChildPermissions(replace, options.PreserveAcl);

    TSequoiaSession::TSubtree nodesToCopy;
    if (IsSequoiaCompositeNodeType(TypeFromId(resolvedSource->Id))) {
        nodesToCopy = SequoiaSession_->FetchSubtree(sourceRootPath);

        // NB: Composite node snapshots do not prolong the life of their children and
        // this can lead to many weird interactions.
        // TODO(h0pless): prohibit this.
        if (resolvedSource->IsSnapshot()) {
            if (nodesToCopy.Nodes.empty()) {
                YT_TLOG_ALERT("Snapshot-locked composite node resolved to a missing node during copy")
                    .With("RequestedNodeId", resolvedSource->Id)
                    .With("ResolvedPath", resolvedSource->Path)
                    .With("OriginalPath", originalSourcePath);
            } else if (resolvedSource->Id != nodesToCopy.Nodes[0].Id) {
                YT_TLOG_ALERT("Snapshot-locked composite node resolved to a different node during copy")
                    .With("RequestedNodeId", resolvedSource->Id)
                    .With("ResolvedNodeId", nodesToCopy.Nodes[0].Id)
                    .With("ResolvedPath", resolvedSource->Path)
                    .With("OriginalPath", originalSourcePath)
                    .With("IsResolvedNodeEmpty", nodesToCopy.Nodes.size() == 1);
            } else {
                YT_TLOG_ALERT("Copying a snapshot of a Sequoia composite node")
                    .With("NodeId", resolvedSource->Id)
                    .With("ResolvedPath", resolvedSource->Path)
                    .With("OriginalPath", originalSourcePath)
                    .With("IsEmpty", nodesToCopy.Nodes.size() == 1);
            }
        }
    } else {
        nodesToCopy.Nodes = {TCypressNodeDescriptor{.Id = resolvedSource->Id, .Path = resolvedSource->Path}};
    }

    auto nodeAncestry = GetNodeAncestry(replace);
    auto sourceInheritableAttributes = SequoiaSession_->FetchInheritableAttributes(
        {nodeAncestry, nodesToCopy.Nodes},
        /*duringCopy*/ true);

    auto destinationInheritedAttributes = NCypressProxy::CalculateInheritedAttributes(
        nodeAncestry,
        sourceInheritableAttributes);

    std::vector<TCypressNodeDescriptor> removedNodes;
    auto [destinationParentId, attachmentPointNodeId, targetKey] = ReplaceSubtreeWithMapNodeChain(
        destinationSuffixDirectoryTokens,
        destinationInheritedAttributes.Get(),
        force,
        &removedNodes);

    ValidateCopyFromSourcePermissions(
        *resolvedSource,
        nodesToCopy,
        options.Mode);

    // The removed subtree's root comes first in mangled-path order.
    // Check containment explicitly since real-path order differs.
    const bool sourceRemovedWithDestination =
        !removedNodes.empty() &&
        (sourceRootPath == removedNodes.front().Path ||
         IsAncestorPath(removedNodes.front().Path, sourceRootPath));
    if (options.Mode == ENodeCloneMode::Move && !sourceRemovedWithDestination) {
        auto sourceParentId = resolvedSource->ParentId;
        // Since source is not a scion (because they cannot be copied) it has at
        // least one ancestor in Sequoia.
        YT_VERIFY(sourceParentId);

        SequoiaSession_->DetachAndRemoveSubtree(
            nodesToCopy,
            sourceParentId,
            /*detachInLatePrepare*/ false);
    }

    auto destinationRootPath = JoinNestedNodesToPath(Path_, destinationSuffixDirectoryTokens);
    auto logSubtree = IsRecursiveCopyAccessLogEnabled(Bootstrap_) &&
        !GetSuppressAccessLogging(context->RequestHeader());
    std::vector<TNodeId> clonedNodeIds;
    auto destinationId = SequoiaSession_->CopySubtree(
        nodesToCopy,
        sourceInheritableAttributes,
        destinationRootPath,
        destinationParentId,
        destinationInheritedAttributes.Get(),
        ResolvedPrerequisiteRevisions_,
        options,
        logSubtree ? &clonedNodeIds : nullptr);

    ToProto(response->mutable_node_id(), destinationId);

    context->AnnotateResponse()
        .With("NodeId", destinationId);

    FinishSequoiaSessionAndReply(context, CellIdFromObjectId(attachmentPointNodeId), /*commitSession*/ true);

    YT_LOG_ACCESS(
        context,
        resolvedSource->Id,
        sourceRootPath.Underlying(),
        {{"destination_id", ToString(destinationId)},
         {"destination_path", Path_.Underlying()}},
        options.Mode == ENodeCloneMode::Move ? "Move" : "Copy");

    if (logSubtree) {
        if (nodesToCopy.Nodes.size() != clonedNodeIds.size()) {
            YT_TLOG_ALERT("Mismatched node counts while logging recursive copy")
                .With("SourceNodeCount", nodesToCopy.Nodes.size())
                .With("ClonedNodeCount", clonedNodeIds.size());
        } else {
            auto sourceRootPathLength = sourceRootPath.Underlying().size();
            for (int i = 1; i < std::ssize(nodesToCopy.Nodes); ++i) {
                const auto& sourceNode = nodesToCopy.Nodes[i];
                if (!IsAccessLoggedType(TypeFromId(sourceNode.Id))) {
                    continue;
                }

                auto relativePath = TYPathBuf(sourceNode.Path.Underlying()).SubStr(sourceRootPathLength);
                YT_LOG_ACCESS(
                    context,
                    sourceNode.Id,
                    sourceRootPath.Underlying(),
                    {
                        {"destination_id", ToString(clonedNodeIds[i])},
                        {"destination_path", Path_.Underlying()},
                    },
                    options.Mode == ENodeCloneMode::Move ? "Move" : "Copy",
                    relativePath);
            }
        }
    }
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, Unlock)
{
    context->AnnotateRequest();

    SequoiaSession_->ValidateTransactionPresence();

    ValidateEmptyUnresolvedSuffix(
        GetRequestTargetYPath(context->GetRequestHeader()),
        /*methodUnsupportedForAttributes*/ context->GetMethod());

    ValidatePermissionForThis(EPermission::Read);

    SequoiaSession_->UnlockNode(Id_, IsSnapshot());

    context->AnnotateResponse();

    FinishSequoiaSessionAndReply(context, CellIdFromObjectId(Id_), /*commitSession*/ true);
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, Alter)
{
    ValidateEmptyUnresolvedSuffix(GetRequestTargetYPath(context->GetRequestHeader()));

    context->AnnotateRequest()
        .With("Dynamic", YT_OPTIONAL_FROM_PROTO(*request, dynamic))
        .With("UpstreamReplicaId", YT_OPTIONAL_FROM_PROTO(*request, upstream_replica_id, NTabletClient::TTableReplicaId))
        .With("SchemaModification", YT_OPTIONAL_FROM_PROTO(*request, schema_modification, NTableClient::ETableSchemaModification))
        .With("ReplicationProgress", YT_OPTIONAL_FROM_PROTO(*request, replication_progress, NChaosClient::TReplicationProgress))
        .With("SchemaId", YT_OPTIONAL_FROM_PROTO(*request, schema_id, TObjectId))
        .With("ClipTimestamp", YT_OPTIONAL_FROM_PROTO(*request, clip_timestamp, TTimestamp));

    // Permission validation is handled by master.
    AbortSequoiaSessionForLaterForwardingToMaster({
        .EffectiveAcl = GetThisSerializedEffectiveAcl(),
    });
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, Lock)
{
    SequoiaSession_->ValidateTransactionPresence();

    auto mode = FromProto<ELockMode>(request->mode());
    auto childKey = YT_OPTIONAL_FROM_PROTO(*request, child_key);
    auto attributeKey = YT_OPTIONAL_FROM_PROTO(*request, attribute_key);
    auto timestamp = FromProto<NTransactionClient::TTimestamp>(request->timestamp());
    auto waitable = request->waitable();

    context->AnnotateRequest()
        .With("Mode", mode)
        .With("Key", MakeFormatterWrapper([&] (TStringBuilderBase* builder) { if (childKey) { builder->AppendFormat("Child[%v]", *childKey); } else if (attributeKey) { builder->AppendFormat("Attribute[%v]", *attributeKey); } else { builder->AppendString("None"); } }))
        .With("Waitable", waitable);

    ValidateEmptyUnresolvedSuffix(
        GetRequestTargetYPath(context->RequestHeader()),
        /*methodUnsupportedForAttributes*/ context->GetMethod());

    ValidatePermissionForThis(
        mode == ELockMode::Snapshot ? EPermission::Read : EPermission::Write);

    CheckLockRequest(mode, childKey, attributeKey)
        .ThrowOnError();

    auto lockId = SequoiaSession_->LockNodeExplicitly(Id_, mode, childKey, attributeKey, timestamp, waitable);

    // TODO(cherepashka): add response for `Lock` into sequoia response keeper via dataless write rows.
    SequoiaSession_->Commit(CellIdFromObjectId(Id_));

    const auto& stateAttribute = EInternedAttributeKey::State.Unintern();
    auto asyncLockAcquired = waitable
        ? SequoiaSession_->FetchSingleObjectAttributes(
            lockId,
            TAttributeFilter({stateAttribute}))
            .Apply(BIND([&] (const IConstAttributeDictionaryPtr& attributes) {
                return attributes->Get<ELockState>(stateAttribute) == ELockState::Acquired;
            }))
        : MakeFuture(true);

    const auto& externalCellTagAttribute = EInternedAttributeKey::ExternalCellTag.Unintern();
    const auto& revisionAttribute = EInternedAttributeKey::Revision.Unintern();

    auto asyncNodeAttributes = SequoiaSession_->FetchSingleObjectAttributes(
        Id_,
        TAttributeFilter({externalCellTagAttribute, revisionAttribute}));

    auto nodeLocked = WaitForFast(asyncLockAcquired)
        .ValueOrThrow();
    auto nodeAttributes = WaitFor(asyncNodeAttributes)
        .ValueOrThrow();

    auto revision = nodeLocked
        ? nodeAttributes->Get<NHydra::TRevision>(revisionAttribute)
        : NHydra::NullRevision;
    auto nativeCellTag = CellTagFromId(Id_);
    auto externalCellTag = nodeAttributes
        ->Find<TCellTag>(externalCellTagAttribute)
        .value_or(nativeCellTag);

    auto externalTransactionId = externalCellTag == nativeCellTag
        ? SequoiaSession_->GetCurrentCypressTransactionId()
        : MakeExternalizedTransactionId(SequoiaSession_->GetCurrentCypressTransactionId(), nativeCellTag);

    ToProto(response->mutable_lock_id(), lockId);
    ToProto(response->mutable_node_id(), Id_);
    ToProto(response->mutable_external_transaction_id(), externalTransactionId);
    response->set_external_cell_tag(ToProto(externalCellTag));
    response->set_revision(ToProto(revision));

    context->AnnotateResponse()
        .With("LockId", lockId)
        .With("ExternalCellTag", externalCellTag)
        .With("ExternalTransactionId", externalTransactionId)
        .WithFormat("Revision", "%x", revision);

    context->Reply();
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, LockCopyDestination)
{
    SequoiaSession_->ValidateTransactionPresence();

    auto force = request->force();
    auto ignoreExisting = request->ignore_existing();
    auto lockExisting = request->lock_existing();
    auto preserveAcl = request->preserve_acl();
    auto recursive = request->recursive();

    auto inplace = request->inplace();
    auto targetPath = GetRequestTargetYPath(context->RequestHeader());
    auto replace = IsEmptyUnresolvedSuffix(targetPath);

    context->AnnotateRequest()
        .With("Force", force)
        .With("IgnoreExisting", ignoreExisting)
        .With("LockExisting", lockExisting)
        .With("Replace", replace)
        .With("Inplace", inplace)
        .With("PreserveAcl", preserveAcl)
        .With("Recursive", recursive)
        .With("TransactionId", SequoiaSession_->GetCurrentCypressTransactionId());

    auto targetDirectoryPathParts = ParseUnresolvedSuffixOnNodeCreation(
        targetPath,
        recursive,
        context->GetMethod());

    if (ignoreExisting && force) {
        THROW_ERROR_EXCEPTION("Cannot specify both \"ignore_existing\" and \"force\" options simultaneously");
    }

    if (replace && !force && !inplace) {
        if (!ignoreExisting) {
            ThrowAlreadyExists(Path_);
        }

        if (lockExisting) {
            SequoiaSession_->LockNodeImplicitly(
                Id_,
                ELockMode::Exclusive,
                /*childKey*/ std::nullopt,
                /*attributeKey*/ std::nullopt);
        }

        ToProto(response->mutable_existing_node_id(), Id_);
        context->AnnotateResponse()
            .With("ExistingNodeId", Id_);

        FinishSequoiaSessionAndReply(context, CellIdFromObjectId(Id_), lockExisting);
        return;
    }

    if (!replace && !IsSequoiaCompositeNodeType(TypeFromId(Id_))) {
        ThrowCannotHaveChildren(Path_);
    }

    // The node inside which the cloned node must be created. Usually it's the current one.
    auto parentNodeId = Id_;
    if (!inplace) {
        std::string childNodeKey;
        if (replace) {
            if (!ParentId_) {
                ThrowCannotReplaceNode(Path_);
            }

            parentNodeId = ParentId_;
            childNodeKey = Path_.GetBaseName();
        } else {
            childNodeKey = targetDirectoryPathParts.front();
        }

        // This lock ensures that both parent node and child node won't change before AssembleTreeCopy is called.
        // For inplace copy this is not needed, since the node is freshly created under current transaction.
        SequoiaSession_->LockNodeImplicitly(
            parentNodeId,
            ELockMode::Shared,
            childNodeKey,
            /*attributeKey*/ std::nullopt);
    }

    ValidateAddChildPermissions(replace && !inplace, preserveAcl);

    // TODO(h0pless): Fetch accounts and inheritable attributes from Sequoia tables once those are replicated.
    // For now Get request to master is good enough. Please note, that it's technically racy.

    auto nodeAncestry = GetNodeAncestry(replace);
    auto inheritedAttributes = NCypressProxy::CalculateInheritedAttributes(
        nodeAncestry,
        SequoiaSession_->FetchInheritableAttributes(
            nodeAncestry,
            /*duringCopy*/ true));

    const auto& accountIdAttribute = EInternedAttributeKey::AccountId.Unintern();

    auto asyncAccountId = SequoiaSession_->FetchSingleObjectAttributes(
        parentNodeId,
        TAttributeFilter({accountIdAttribute}))
        .Apply(BIND([&] (const IConstAttributeDictionaryPtr& attributes) {
            return attributes->Get<TAccountId>(accountIdAttribute);
        }));

    auto accountId = WaitFor(asyncAccountId)
        .ValueOrThrow();

    // TODO(h0pless): Maybe create all nodes all the way up to PARENT node? See LockCopyDestination in master.
    // I think both should be done simultaneously to facilitate the transition.

    auto nativeCellTag = CellTagFromId(Id_);
    context->AnnotateResponse()
        .With("NativeCellTag", nativeCellTag)
        .With("AccountId", accountId)
        .With("EffectiveInheritedAttributes", inheritedAttributes->ListPairs());

    response->set_sequoia_destination(true);
    response->set_native_cell_tag(ToProto(nativeCellTag));
    ToProto(response->mutable_account_id(), accountId);
    ToProto(response->mutable_effective_inheritable_attributes(), *inheritedAttributes);

    FinishSequoiaSessionAndReply(context, CellIdFromObjectId(parentNodeId), !inplace);
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, LockCopySource)
{
    SequoiaSession_->ValidateTransactionPresence();

    auto mode = FromProto<ENodeCloneMode>(request->mode());

    context->AnnotateRequest()
        .With("Mode", mode)
        .With("Transaction", SequoiaSession_->GetCurrentCypressTransactionId());

    const auto& connector = Bootstrap_->GetMasterConnector();
    auto maxSubtreeSize = connector->GetMaxCopiableSubtreeSize();

    i64 subtreeSize = 0;
    auto nodesToCopy = SequoiaSession_->FetchSubtree(Path_);
    if (std::ssize(nodesToCopy.Nodes) > maxSubtreeSize) {
        THROW_ERROR_EXCEPTION("Subtree is too large for cross-cell copy")
            .With("subtree_size", subtreeSize)
            .With("max_subtree_size", maxSubtreeSize);
    }

    ValidateCopyFromSourcePermissions(
        ResolveResult_,
        nodesToCopy,
        mode);

    auto lockMode = mode == ENodeCloneMode::Copy ? ELockMode::Snapshot : ELockMode::Exclusive;
    std::vector<TFuture<std::vector<TCypressChildDescriptor>>> asyncNodesInfo;
    for (const auto& currentNode : nodesToCopy.Nodes) {
        SequoiaSession_->LockNodeImplicitly(
            currentNode.Id,
            lockMode,
            /*childKey*/ std::nullopt,
            /*attributeKey*/ std::nullopt);

        if (IsSequoiaCompositeNodeType(TypeFromId(currentNode.Id))) {
            // This is suboptimal. All the information that might be needed here is already present, and this slows the code
            // down for the sake of convinience.
            // TODO(h0pless): Implement tree traverser once ACLs are implemented.
            asyncNodesInfo.push_back(SequoiaSession_->FetchChildren(currentNode.Id));
        }
    }

    auto nodesInfo = WaitFor(AllSucceeded(asyncNodesInfo))
        .ValueOrThrow();

    // It's important that parent node is saved before its children are.
    for (const auto& currentNodeInfo : nodesInfo) {
        if (currentNodeInfo.empty()) {
            // Node has no children, saving up on the response space.
            continue;
        }

        auto* nodeIdToChildrenEntry = response->add_node_id_to_children();

        auto parentId = currentNodeInfo[0].ParentId;
        ToProto(nodeIdToChildrenEntry->mutable_node_id(), parentId);

        for (const auto& currentChildInfo : currentNodeInfo) {
            auto* childEntry = nodeIdToChildrenEntry->add_children();
            childEntry->set_key(currentChildInfo.ChildKey);
            ToProto(childEntry->mutable_id(), currentChildInfo.ChildId);
        }
    }

    auto reign = connector->GetMasterReign();
    response->set_version(reign);
    ToProto(response->mutable_root_node_id(), Id_);

    context->AnnotateResponse()
        .With("NodeCount", response->node_id_to_children_size());

    FinishSequoiaSessionAndReply(context, CellIdFromObjectId(Id_), /*commitSession*/ true);

    if (IsRecursiveCopyAccessLogEnabled(Bootstrap_) &&
        !GetSuppressAccessLogging(context->RequestHeader()))
    {
        auto rootPathLength = Path_.Underlying().size();
        for (int i = 1; i < std::ssize(nodesToCopy.Nodes); ++i) {
            const auto& node = nodesToCopy.Nodes[i];
            if (!IsAccessLoggedType(TypeFromId(node.Id))) {
                continue;
            }

            auto relativePath = TYPathBuf(node.Path.Underlying()).SubStr(rootPathLength);
            YT_LOG_ACCESS(
                context,
                node.Id,
                Path_.Underlying(),
                /*additionalAttributes*/ {},
                /*methodOverride*/ std::nullopt,
                relativePath);
        }
    }
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, CalculateInheritedAttributes)
{
    SequoiaSession_->ValidateTransactionPresence();

    auto dstInheritedAttributes = NYTree::FromProto(request->dst_attributes());

    const auto& masterConnector = Bootstrap_->GetMasterConnector();

    context->AnnotateRequest()
        .With("DestinationInheritedAttributes", dstInheritedAttributes->ListPairs())
        .With("ShouldCalculateInheritedAttributes", true);

    auto sourceSubtree = SequoiaSession_->FetchSubtree(Path_);
    auto sourceInheritableAttributes = SequoiaSession_->FetchInheritableAttributes(
        sourceSubtree.Nodes,
        /*duringCopy*/ true);

    auto inheritableAttributes = masterConnector->GetSupportedInheritableDuringCopyAttributeKeys();

    TInheritedAttributesCalculator attributeCalculator;
    attributeCalculator.ChangeNode(sourceSubtree.Nodes.front().Path.GetDirPath(), dstInheritedAttributes.Get());

    for (const auto& node : sourceSubtree.Nodes) {
        auto sourceAttributes = GetOrCrash(sourceInheritableAttributes, node.Id);
        attributeCalculator.ChangeNode(node.Path, sourceAttributes.Get());

        if (IsSequoiaCompositeNodeType(TypeFromId(node.Id))) {
            continue;
        }

        decltype(response->add_node_to_attribute_deltas()) delta = nullptr;
        for (const auto& [key, inheritedValue] : attributeCalculator.GetParentInheritedAttributes()->ListPairs()) {
            auto currentValue = sourceAttributes->FindYson(key);
            if (!currentValue || currentValue == inheritedValue) {
                continue;
            }

            if (!delta) {
                delta = response->add_node_to_attribute_deltas();
                ToProto(delta->mutable_node_id(), node.Id);
            }

            auto* attributeOverrideDictionary = delta->mutable_attributes();
            auto* attributeOverride = attributeOverrideDictionary->add_attributes();
            attributeOverride->set_key(key);
            attributeOverride->set_value(ToProto(inheritedValue));
        }
    }

    context->AnnotateResponse()
        .With("NodeToAttributeDeltasSize", response->node_to_attribute_deltas_size());

    FinishSequoiaSessionAndReply(context, CellIdFromObjectId(Id_), /*commitSession*/ false);
}

DEFINE_YPATH_SERVICE_METHOD(TNodeProxy, AssembleTreeCopy)
{
    if (!request->sequoia_destination()) {
        InvokeResult_ = TForwardToMasterPayload{};
        return;
    }

    SequoiaSession_->ValidateTransactionPresence();

    auto force = request->force();
    auto inplace = request->inplace();
    auto preserveModificationTime = request->preserve_modification_time();
    auto preserveAcl = request->preserve_acl();
    context->AnnotateRequest(/*flush*/ false)
        .With("RootNodeId", MakeVersionedNodeId(Id_))
        .With("Force", force)
        .With("Inplace", inplace)
        .With("PreserveModificationTime", preserveModificationTime)
        .With("PreserveAcl", preserveAcl);

    auto rootNodeId = FromProto<TNodeId>(request->root_node_id());

    auto unresolvedDestinationSuffix = TYPath(GetRequestTargetYPath(context->GetRequestHeader()));
    auto destinationSuffixPathParts = ParseUnresolvedSuffixOnNodeCreation(
        unresolvedDestinationSuffix,
        /*recursive*/ true,
        context->GetMethod());
    auto replace = destinationSuffixPathParts.empty();
    auto nodeAncestry = GetNodeAncestry(replace);
    // NB: Check for recursive creation was done during LockCopyDestination.
    auto [destinationParentId, attachmentPointNodeId, targetKey] = ReplaceSubtreeWithMapNodeChain(
        destinationSuffixPathParts,
        NCypressProxy::CalculateInheritedAttributes(
            nodeAncestry,
            SequoiaSession_->FetchInheritableAttributes(
                nodeAncestry,
                /*duringCopy*/ false))
            .Get(),
        force);

    // Sanity checks.
    YT_TLOG_ALERT_AND_THROW_IF(
        request->node_id_to_children_size() == 0,
        "Empty list received when attempting to assemble tree copy");
    YT_TLOG_ALERT_AND_THROW_IF(
        rootNodeId != FromProto<TNodeId>(request->node_id_to_children()[0].node_id()),
        "Received malformed request to assemble tree copy")
        .With("RootNodeId", rootNodeId)
        .With("FirstElementInMapping", FromProto<TNodeId>(request->node_id_to_children()[0].node_id()));

    TNodeIdToChildDescriptors nodeIdToChildren;
    for (const auto& nodeIdToChild : request->node_id_to_children()) {
        auto nodeId = FromProto<TNodeId>(nodeIdToChild.node_id());
        std::vector<TCypressChildDescriptor> children;
        children.reserve(nodeIdToChild.children_size());
        for (const auto& childInfo : nodeIdToChild.children()) {
            auto childId = FromProto<TNodeId>(childInfo.id());
            children.push_back({
                .ParentId = nodeId,
                .ChildId = childId,
                .ChildKey = childInfo.key(),
            });
            EmplaceDefault(nodeIdToChildren, childId);
        }
        nodeIdToChildren[nodeId] = std::move(children);
    }

    auto linkNodeIdsView = nodeIdToChildren
        | std::views::keys
        | std::views::filter([] (TNodeId nodeId) {
            return IsLinkType(TypeFromId(nodeId));
        });
    auto linkNodeIds = std::vector(std::ranges::begin(linkNodeIdsView), std::ranges::end(linkNodeIdsView));
    auto linkNodeIdToTargetPath = WaitFor(SequoiaSession_->FetchNodeAttributesFromMaster(
        linkNodeIds,
        TAttributeFilter({EInternedAttributeKey::TargetPath.Unintern()})))
        .ValueOrThrow();

    auto destinationRootPath = PathJoin(
        Path_,
        TRelativePath::MakeCanonicalPathOrThrow(unresolvedDestinationSuffix));
    SequoiaSession_->AssembleTreeCopy(
        rootNodeId,
        destinationParentId,
        destinationRootPath,
        preserveAcl,
        preserveModificationTime,
        nodeIdToChildren,
        linkNodeIdToTargetPath);

    context->AnnotateResponse()
        .With("NodeId", rootNodeId);

    ToProto(response->mutable_node_id(), rootNodeId);

    FinishSequoiaSessionAndReply(context, CellIdFromObjectId(attachmentPointNodeId), /*commitSession*/ true);

    YT_LOG_ACCESS_IF(
        IsAccessLoggedType(TypeFromId(rootNodeId)),
        context,
        rootNodeId,
        destinationRootPath.Underlying());

    if (IsRecursiveCopyAccessLogEnabled(Bootstrap_) &&
        !GetSuppressAccessLogging(context->RequestHeader()))
    {
        VisitSubtreeWithRelativePaths(
            rootNodeId,
            [&] (TNodeId nodeId) {
                const auto& childDescriptors = GetOrCrash(nodeIdToChildren, nodeId);
                std::vector<std::pair<std::string, TNodeId>> children;
                children.reserve(childDescriptors.size());
                for (const auto& child : childDescriptors) {
                    children.emplace_back(child.ChildKey, child.ChildId);
                }
                return children;
            },
            [&] (TNodeId nodeId, TYPathBuf relativePath) {
                if (!IsAccessLoggedType(TypeFromId(nodeId))) {
                    return;
                }

                YT_LOG_ACCESS(
                    context,
                    nodeId,
                    destinationRootPath.Underlying(),
                    /*additionalAttributes*/ {},
                    /*methodOverride*/ std::nullopt,
                    relativePath);
            });
    }
}

////////////////////////////////////////////////////////////////////////////////

//! Document and Orchid nodes are opaque from Sequoia's point of view: their
//! content cannot be resolved via Sequoia tables. Requests reaching into that
//! content are forwarded to master; a small set of object-level requests is
//! served at cypress proxies.
class TDocumentNodeProxy
    : public TNodeProxy
{
public:
    using TNodeProxy::TNodeProxy;

private:
    bool DoInvoke(const ISequoiaServiceContextPtr& context) override
    {
        auto tokenType = ParseUnresolvedSuffix(
            GetRequestTargetYPath(context->GetRequestHeader()),
            /*partLimit*/ 0)
            .Tokenizer
            .GetType();

        if (tokenType == NYPath::ETokenType::At ||
            tokenType == NYPath::ETokenType::EndOfStream)
        {
            return TNodeProxy::DoInvoke(context);
        }

        AnnotateBasicRequest(context);
        context->AnnotateRequest();

        auto permission = IsRequestMutating(context->RequestHeader())
            ? EPermission::Write
            : EPermission::Read;
        ValidatePermissionForThis(permission);

        AbortSequoiaSessionForLaterForwardingToMaster();
        return true;
    }

    void GetSelf(TReqGet* request, TRspGet* /*response*/, const TCtxGetPtr& context) override
    {
        auto attributeFilter = request->has_attributes()
            ? FromProto<TAttributeFilter>(request->attributes())
            : TAttributeFilter();

        context->AnnotateRequest()
            .With("AttributeFilter", attributeFilter);

        ValidatePermissionForThis(EPermission::Read);

        // NB: For documents such request does not return attributes.
        AbortSequoiaSessionForLaterForwardingToMaster();
    }

    void ListSelf(
        TReqList* /*request*/,
        TRspList* /*response*/,
        const TCtxListPtr& context) override
    {
        context->AnnotateRequest();
        ValidatePermissionForThis(EPermission::Read);
        AbortSequoiaSessionForLaterForwardingToMaster();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TOrchidNodeProxy
    : public TNodeProxy
{
public:
    using TNodeProxy::TNodeProxy;

private:
    bool DoInvoke(const ISequoiaServiceContextPtr& context) override
    {
        auto tokenType = ParseUnresolvedSuffix(
            GetRequestTargetYPath(context->GetRequestHeader()),
            /*partLimit*/ 0)
            .Tokenizer
            .GetType();

        if (tokenType == NYPath::ETokenType::At) {
            return TNodeProxy::DoInvoke(context);
        }

        if (tokenType == NYPath::ETokenType::EndOfStream) {
            const auto& method = context->GetMethod();
            if (method == "Remove" ||
                method == "GetBasicAttributes" ||
                method == "Create" ||
                method == "CheckPermission")
            {
                return TNodeProxy::DoInvoke(context);
            }
        }

        AnnotateBasicRequest(context);
        context->AnnotateRequest();

        // Only forwarded self-request requires a permission check.
        if (tokenType == NYPath::ETokenType::EndOfStream) {
            // Orchid is read-only, so a Read check suffices regardless of the method.
            ValidatePermissionForThis(EPermission::Read);
        }

        AbortSequoiaSessionForLaterForwardingToMaster();
        return true;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TMapLikeNodeProxy
    : public TNodeProxy
{
public:
    using TNodeProxy::TNodeProxy;

private:
    // TODO(h0pless): This class can be moved to helpers.
    // It only uses Owner_->SequoiaSession_, it's safe to change owner's type from proxy to transaction.
    //! This class consumes YSON, builds tree and attaches it to its parent.
    class TTreeBuilder
        : public NYson::TForwardingYsonConsumer
    {
    public:
        // NB: If #subtreePath is "//a/b/c" then #parentId is the ID of "//a/b".
        explicit TTreeBuilder(
            TSequoiaSession* session,
            TAbsolutePath subtreePath,
            TNodeId parentId,
            const IAttributeDictionary* inheritedAttributes,
            TSuppressableAccessTrackingOptions options)
            : UncaughtExceptions_(std::uncaught_exceptions())
            , Session_(session)
            , InheritedAttributes_(inheritedAttributes)
            , AccessTrackingOptions_(std::move(options))
            , CurrentPath_(std::move(subtreePath))
        {
            YT_VERIFY(Session_);

            CurrentAncestors_.push(parentId);
        }

        ~TTreeBuilder()
        {
            if (std::uncaught_exceptions() == UncaughtExceptions_) {
                // Failure here means that the tree is not fully constructed yet.
                YT_VERIFY(CurrentAncestors_.size() == 1);
            }
        }

        void OnMyKeyedItem(TStringBuf key) override
        {
            CurrentPath_.Append(key);
        }

        void OnMyBeginMap() override
        {
            auto nodeId = CreateNode(EObjectType::SequoiaMapNode);
            CurrentAncestors_.push(nodeId);
        }

        void OnMyEndMap() override
        {
            CurrentPath_.RemoveLastSegment();
            CurrentAncestors_.pop();
        }

        void OnMyStringScalar(TStringBuf value) override
        {
            CreateNonCompositeNodeAndPopItsKey(EObjectType::StringNode, value);
        }

        void OnMyInt64Scalar(i64 value) override
        {
            CreateNonCompositeNodeAndPopItsKey(EObjectType::Int64Node, value);
        }

        void OnMyUint64Scalar(ui64 value) override
        {
            CreateNonCompositeNodeAndPopItsKey(EObjectType::Uint64Node, value);
        }

        void OnMyDoubleScalar(double value) override
        {
            CreateNonCompositeNodeAndPopItsKey(EObjectType::DoubleNode, value);
        }

        void OnMyBooleanScalar(bool value) override
        {
            CreateNonCompositeNodeAndPopItsKey(EObjectType::BooleanNode, value);
        }

        void OnMyEntity() override
        {
            THROW_ERROR_EXCEPTION("Entity nodes cannot be created inside Sequoia");
        }

        void OnMyBeginList() override
        {
            THROW_ERROR_EXCEPTION("List nodes cannot be created inside Sequoia");
        }

        void OnMyBeginAttributes() override
        {
            YT_ASSERT(!AttributeConsumer_);
            Attributes_ = CreateEphemeralAttributes();
            AttributeConsumer_ = std::make_unique<TAttributeConsumer>(Attributes_.Get());
            Forward(AttributeConsumer_.get(), nullptr, NYson::EYsonType::MapFragment);
        }

        void OnMyEndAttributes() override
        {
            AttributeConsumer_.reset();
            YT_ASSERT(Attributes_);
        }

    private:
        const int UncaughtExceptions_;
        TSequoiaSession* const Session_;
        const IAttributeDictionary* const InheritedAttributes_;
        const TSuppressableAccessTrackingOptions AccessTrackingOptions_;

        std::stack<TNodeId, std::vector<TNodeId>> CurrentAncestors_;
        TAbsolutePath CurrentPath_;
        std::unique_ptr<TAttributeConsumer> AttributeConsumer_;
        IAttributeDictionaryPtr Attributes_;

        template <class T>
        void CreateNonCompositeNodeAndPopItsKey(EObjectType type, const T& value)
        {
            auto nodeId = CreateNode(type);
            Session_->SetNode(
                nodeId,
                NYson::ConvertToYsonString(value),
                AccessTrackingOptions_);

            CurrentPath_.RemoveLastSegment();
        }

        TNodeId CreateNode(EObjectType type)
        {
            auto nodeId = Session_->CreateNode(
                type,
                CurrentPath_,
                Attributes_.Get(),
                InheritedAttributes_,
                CurrentAncestors_.top(),
                AccessTrackingOptions_);
            Attributes_.Reset();

            return nodeId;
        }
    };

    class TMapNodeSetter
        : public TTypedConsumer
    {
    public:
        TMapNodeSetter(
            TSequoiaSession* session,
            TAbsolutePath path,
            TNodeId nodeId,
            const IAttributeDictionary* inheritedAttributes,
            TSuppressableAccessTrackingOptions options)
            : Session_(session)
            , Path_(std::move(path))
            , Id_(nodeId)
            , InheritedAttributes_(inheritedAttributes)
            , AccessTrackingOptions_(std::move(options))
        {
            YT_VERIFY(Session_);
            YT_VERIFY(IsSequoiaCompositeNodeType(TypeFromId(nodeId)));
        }

        void OnMyBeginAttributes() override
        {
            YT_ASSERT(!AttributeConsumer_);
            Attributes_ = CreateEphemeralAttributes();
            AttributeConsumer_ = std::make_unique<TAttributeConsumer>(Attributes_.Get());
            Forward(AttributeConsumer_.get(), nullptr, NYson::EYsonType::MapFragment);
        }

        void OnMyEndAttributes() override
        {
            AttributeConsumer_.reset();

            std::vector<TMultisetAttributesSubrequest> subrequests;
            for (auto& [key, value] : Attributes_->ListPairs()) {
                subrequests.push_back({
                    .AttributeKey = std::move(key),
                    .Value = std::move(value),
                });
            }
            Attributes_.Reset();

            Session_->MultisetNodeAttributes(
                Id_,
                TYPathBuf("/@"),
                subrequests,
                /*force*/ false,
                /*effectiveAcl*/ {},
                AccessTrackingOptions_);
        }

    private:
        TSequoiaSession* const Session_;
        const TAbsolutePath Path_;
        const TNodeId Id_;
        const IAttributeDictionary* const InheritedAttributes_;
        const TSuppressableAccessTrackingOptions AccessTrackingOptions_;

        std::optional<TTreeBuilder> SubtreeBuilderHolder_;
        std::unique_ptr<TAttributeConsumer> AttributeConsumer_;
        IAttributeDictionaryPtr Attributes_;

        void OnMyKeyedItem(TStringBuf key) override
        {
            YT_ASSERT(!SubtreeBuilderHolder_.has_value());

            auto subtreeRootPath = PathJoin(Path_, key);

            auto& builder = SubtreeBuilderHolder_.emplace(
                Session_,
                std::move(subtreeRootPath),
                Id_,
                InheritedAttributes_,
                AccessTrackingOptions_);
            Forward(&builder, [this] {
                SubtreeBuilderHolder_.reset();
            });
        }

        // TTypedConsumer implementation.
        ENodeType GetExpectedType() override
        {
            return ENodeType::Map;
        }

        void OnMyBeginMap() override
        { }

        void OnMyEndMap() override
        { }
    };

    void SetSelf(TReqSet* request, TRspSet* /*response*/, const TCtxSetPtr& context) override
    {
        auto force = request->force();

        context->AnnotateRequest()
            .With("Recursive", request->recursive())
            .With("Force", force);

        if (!force) {
            THROW_ERROR_EXCEPTION("\"set\" command without \"force\" flag is forbidden; use \"create\" instead");
        }

        ValidatePermissionForThis(EPermission::Write);

        auto subtree = SequoiaSession_->FetchSubtree(Path_);

        ValidatePermissionForSubtree(
            ResolveResult_.NodeAncestry,
            subtree,
            EPermission::Remove,
            /*descendantsOnly*/ true);

        // NB: locks |Id_|.
        SequoiaSession_->ClearSubtree(subtree, AccessTrackingOptions_);

        auto inheritedAttributes = NCypressProxy::CalculateInheritedAttributes(
            ResolveResult_.NodeAncestry,
            SequoiaSession_->FetchInheritableAttributes(
                ResolveResult_.NodeAncestry,
                /*duringCopy*/ false));
        auto setter = TMapNodeSetter(SequoiaSession_.Get(), Path_, Id_, inheritedAttributes.Get(), AccessTrackingOptions_);
        auto producer = ConvertToProducer(NYson::TYsonString(request->value()));
        producer.Run(&setter);

        FinishSequoiaSessionAndReply(context, CellIdFromObjectId(Id_), /*commitSession*/ true);
    }

    void GetSelf(TReqGet* request, TRspGet* response, const TCtxGetPtr& context) override
    {
        auto fullAttributeFilter = request->has_attributes()
            ? FromProto<TAttributeFilter>(request->attributes())
            : TAttributeFilter();

        auto dynamicConfig = Bootstrap_->GetDynamicConfigManager()->GetConfig();
        auto responseSizeLimit = dynamicConfig->DefaultGetResponseSizeLimit;

        context->AnnotateRequest()
            .With("ResponseSizeLimit", responseSizeLimit)
            .With("AttributeFilter", fullAttributeFilter);

        auto masterAttributeFilter = fullAttributeFilter;
        masterAttributeFilter.Remove({EInternedAttributeKey::Opaque.Unintern()});

        ValidatePermissionForThis(EPermission::Read);

        auto acdFetcher = SequoiaSession_->GetAcdFetcher();
        auto [fastAction, matchAceSubjectCallback, intermediateResult] = InitializeCompositeNodeReadValidation();
        auto validatePermission = fastAction != ESecurityAction::Allow;

        struct TNode
        {
            TNodeId Id;
            TIntermediateReadPermissionCheckResult IntermediateResult;
        };

        // Fetch nodes from child nodes table.
        std::vector<TNode> layerToFetch;
        layerToFetch.emplace_back(Id_, intermediateResult);

        TNodeIdToChildDescriptors nodeIdToChildren;
        std::vector<TNodeId> scalarNodeIdsToFetchFromMaster;
        THashSet<TNodeId> opaqueNodeIds;

        while (!layerToFetch.empty()) {
            std::vector<TNode> fetchedParents;
            std::vector<TFuture<std::vector<TCypressChildDescriptor>>> asyncLayerChildren;
            for (auto node : layerToFetch) {
                if (validatePermission && node.IntermediateResult.GetAction() != ESecurityAction::Allow) {
                    // Do not put child in the map, marking no access.
                    continue;
                }
                EmplaceDefault(nodeIdToChildren, node.Id);

                if (auto type = TypeFromId(node.Id); IsSequoiaCompositeNodeType(type)) {
                    fetchedParents.push_back(node);
                    asyncLayerChildren.push_back(SequoiaSession_->FetchChildren(node.Id));
                } else if (IsScalarType(type)) {
                    scalarNodeIdsToFetchFromMaster.push_back(node.Id);
                }
            }

            // This means that we've already fetched all map-nodes.
            if (asyncLayerChildren.empty()) {
                break;
            }

            // NB: An error here will lead to a retry of the whole request.
            auto layerChildren = WaitFor(AllSucceeded(std::move(asyncLayerChildren)))
                .ValueOrThrow();

            i64 layerChildrenCount = 0;
            std::vector<TNode> filteredFetchedParents;
            std::vector<std::vector<TCypressChildDescriptor>> filteredLayerChildren;

            for (auto&& [parent, children] : Zip(fetchedParents, layerChildren)) {
                // Root node must never become opaque, enforce minimum depth of 1.
                // If adding this parent's children would exceed the budget,
                // mark the parent as opaque and skip its children entirely.
                if (parent.Id != Id_ &&
                    !children.empty() &&
                    std::ssize(nodeIdToChildren) + layerChildrenCount + std::ssize(children) > responseSizeLimit)
                {
                    YT_TLOG_TRACE("Node subtree exceeds size limit, marking as opaque")
                        .With("RootId", Id_)
                        .With("ResponseSubtreeSize", std::ssize(nodeIdToChildren))
                        .With("NodeId", parent.Id)
                        .With("NodeChildrenCount", std::ssize(children))
                        .With("CurrentLayerSize", layerChildrenCount)
                        .With("ResponseSizeLimit", responseSizeLimit);
                    opaqueNodeIds.insert(parent.Id);
                    continue;
                }

                layerChildrenCount += std::ssize(children);
                filteredFetchedParents.push_back(parent);
                filteredLayerChildren.push_back(std::move(children));
            }
            std::swap(fetchedParents, filteredFetchedParents);
            std::swap(layerChildren, filteredLayerChildren);

            auto layerChildrenAcds = validatePermission
                ? acdFetcher->Fetch(layerChildren)
                : std::vector<const TAccessControlDescriptor*>{};
            auto childAcdIt = layerChildrenAcds.begin();

            std::vector<TNode> nextLayerToFetch;
            YT_VERIFY(std::ssize(fetchedParents) == std::ssize(layerChildren));
            for (auto&& [parent, children] : Zip(fetchedParents, layerChildren)) {
                for (const auto& child : children) {
                    TIntermediateReadPermissionCheckResult result;
                    if (validatePermission) {
                        const auto* acd = *childAcdIt++;
                        result = parent
                            .IntermediateResult
                            .Put(*acd, matchAceSubjectCallback);
                    }
                    nextLayerToFetch.emplace_back(child.ChildId, result);
                }
                nodeIdToChildren[parent.Id] = std::move(children);
            }
            YT_VERIFY(childAcdIt == layerChildrenAcds.end());
            std::swap(layerToFetch, nextLayerToFetch);
        }

        YT_TLOG_DEBUG("Finished collecting nodes to fetch")
            .With("ResponseSubtreeSize", std::ssize(nodeIdToChildren))
            .With("ScalarNodeCount", std::ssize(scalarNodeIdsToFetchFromMaster))
            .With("MasterAttribueFilter", masterAttributeFilter);

        auto attributesFuture = FetchAttributesForGetRequest(
            SequoiaSession_,
            masterAttributeFilter,
            &nodeIdToChildren,
            &scalarNodeIdsToFetchFromMaster,
            ResolveResult_.NodeAncestry);

        auto nodesWithAttributes = WaitFor(attributesFuture)
            .ValueOrThrow();

        TStringStream stream;
        auto writer = TBufferedBinaryYsonWriter(&stream);
        auto adapter = NYson::TAsyncYsonConsumerAdapter(&writer);

        VisitSequoiaTree(
            Id_,
            &adapter,
            fullAttributeFilter,
            nodeIdToChildren,
            nodesWithAttributes,
            opaqueNodeIds);

        writer.Flush();

        response->set_value(stream.Str());

        MaybeTouchCurrentNode(TYPathProxy::Get, context);
        // Should not throw after this point.

        context->Reply();
    }

    void GetRecursive(
        const TYPath& path,
        TReqGet* request,
        TRspGet* /*response*/,
        const TCtxGetPtr& context) override
    {
        auto attributeFilter = request->has_attributes()
            ? FromProto<TAttributeFilter>(request->attributes())
            : TAttributeFilter();

        context->AnnotateRequest()
            .With("AttributeFilter", attributeFilter);

        // There is no composite node type other than Sequoia map node. If we
        // have unresolved suffix it can be either attribute or non-existent child.
        ThrowNoSuchChild(Path_, ParseFirstPart(path));
    }

    void ListRecursive(
        const TYPath& path,
        TReqList* request,
        TRspList* /*response*/,
        const TCtxListPtr& context) override
    {
        auto attributeFilter = request->has_attributes()
            ? FromProto<TAttributeFilter>(request->attributes())
            : TAttributeFilter();

        context->AnnotateRequest()
            .With("AttributeFilter", attributeFilter);

        // See |TMapLikeNodeProxy::GetRecursive|.
        ThrowNoSuchChild(Path_, ParseFirstPart(path));
    }

    void SetRecursive(
        const TYPath& path,
        TReqSet* request,
        TRspSet* /*response*/,
        const TCtxSetPtr& context) override
    {
        auto recursive = request->recursive();

        context->AnnotateRequest()
            .With("Recursive", recursive)
            .With("Force", request->force());

        ValidatePermissionForThis(EPermission::Write);

        auto unresolvedSuffixTokens = ParseUnresolvedSuffixOnNodeCreation(
            "/" + path,
            recursive,
            context->GetMethod());
        auto destinationPath = JoinNestedNodesToPath(Path_, unresolvedSuffixTokens);
        auto targetName = unresolvedSuffixTokens.back();
        unresolvedSuffixTokens.pop_back();

        if (!recursive && !unresolvedSuffixTokens.empty()) {
            ThrowNoSuchChild(Path_, unresolvedSuffixTokens[0]);
        }

        auto inheritedAttributes = NCypressProxy::CalculateInheritedAttributes(
            ResolveResult_.NodeAncestry,
            SequoiaSession_->FetchInheritableAttributes(
                ResolveResult_.NodeAncestry,
                /*duringCopy*/ false));

        // NB: locks |Id_|.
        auto targetParentId = SequoiaSession_->CreateMapNodeChain(
            Path_,
            Id_,
            inheritedAttributes.Get(),
            unresolvedSuffixTokens,
            AccessTrackingOptions_);

        auto builder = TTreeBuilder(SequoiaSession_.Get(), destinationPath, targetParentId, inheritedAttributes.Get(), AccessTrackingOptions_);
        auto producer = ConvertToProducer(NYson::TYsonString(request->value()));
        producer.Run(&builder);

        FinishSequoiaSessionAndReply(context, CellIdFromObjectId(Id_), /*commitSession*/ true);
    }

    void RemoveRecursive(
        const TYPath& path,
        TReqRemove* request,
        TRspRemove* /*response*/,
        const TCtxRemovePtr& context) override
    {
        auto recursive = request->recursive();
        auto force = request->force();

        context->AnnotateRequest()
            .With("Recursive", recursive)
            .With("Force", force);

        NYPath::TTokenizer tokenizer(path);
        tokenizer.Advance();

        if (tokenizer.GetType() == NYPath::ETokenType::Asterisk) {
            tokenizer.Advance();
            tokenizer.Expect(NYPath::ETokenType::EndOfStream);

            auto subtree = SequoiaSession_->FetchSubtree(Path_);
            ValidatePermissionForThis(EPermission::Write | EPermission::ModifyChildren);
            ValidatePermissionForSubtree(
                ResolveResult_.NodeAncestry,
                subtree,
                EPermission::Remove,
                /*descendantsOnly*/ true);

            SequoiaSession_->ClearSubtree(subtree, AccessTrackingOptions_);

            FinishSequoiaSessionAndReply(context, CellIdFromObjectId(Id_), /*commitSession*/ true);
            return;
        }

        tokenizer.Expect(NYPath::ETokenType::Literal);

        // There is no composite node type other than Sequoia map node. If we
        // have unresolved suffix it can be either attribute or non-existent child.
        // Flag force was specifically designed to ignore this error.
        if (!force) {
            ThrowNoSuchChild(Path_, tokenizer.GetLiteralValue());
        }

        FinishSequoiaSessionAndReply(context, CellIdFromObjectId(Id_), /*commitSession*/ false);
    }

    void ListSelf(TReqList* request, TRspList* response, const TCtxListPtr& context) override
    {
        auto attributeFilter = request->has_attributes()
            ? FromProto<TAttributeFilter>(request->attributes())
            : TAttributeFilter();

        // NB: Limit works for list, and not for get. This is a weird decision, but
        // let's just mirror the behaviour of Cypress here.
        auto limit = YT_OPTIONAL_FROM_PROTO(*request, limit);
        context->AnnotateRequest()
            .With("AttributeFilter", attributeFilter)
            .With("Limit", limit);

        if (limit && limit < 0) {
            THROW_ERROR_EXCEPTION("Limit is negative")
                .With("limit", limit);
        }

        ValidatePermissionForThis(EPermission::Read);

        TAsyncYsonWriter writer;

        auto children = WaitFor(SequoiaSession_->FetchChildren(Id_))
            .ValueOrThrow();

        if (limit && std::ssize(children) > limit) {
            children.resize(*limit);
            writer.OnBeginAttributes();
            writer.OnKeyedItem("incomplete");
            writer.OnBooleanScalar(true);
            writer.OnEndAttributes();
        }

        auto attributesFuture = FetchAttributesForListRequest(
            SequoiaSession_,
            attributeFilter,
            &children,
            ResolveResult_.NodeAncestry);

        auto nodesWithAttributes = WaitFor(attributesFuture)
            .ValueOrThrow();

        auto acdFetcher = SequoiaSession_->GetAcdFetcher();
        auto [fastAction, matchAceSubjectCallback, intermediateResult] = InitializeCompositeNodeReadValidation();
        auto validatePermission = attributeFilter && !attributeFilter.IsEmpty() && fastAction != ESecurityAction::Allow;

        auto childrenAcds = validatePermission
            ? acdFetcher->Fetch({children})
            : std::vector<const TAccessControlDescriptor*>{};
        auto childAcdIt = childrenAcds.begin();

        auto checkAccessGranted = [&] {
            if (!validatePermission) {
                return true;
            }
            const auto* acd = *childAcdIt++;
            return intermediateResult.Put(*acd, matchAceSubjectCallback).GetAction() == ESecurityAction::Allow;
        };

        writer.OnBeginList();

        for (const auto& child : children) {
            auto accessGranted = checkAccessGranted();
            if (attributeFilter && !attributeFilter.IsEmpty()) {
                const auto& attributes = GetOrCrash(nodesWithAttributes, child.ChildId);
                if (std::holds_alternative<TMissingNodeTag>(attributes)) {
                    continue; // Omit the node;
                }

                writer.OnListItem();

                if (accessGranted) {
                    WriteAttributeDictionary(
                        &writer,
                        *std::get<IAttributeDictionaryPtr>(attributes),
                        attributeFilter,
                        /*stable*/ true);
                }
            } else {
                writer.OnListItem();
            }
            writer.OnStringScalar(child.ChildKey);
        }
        YT_VERIFY(childAcdIt == childrenAcds.end());

        writer.OnEndList();

        auto result = WaitForFast(writer.Finish())
            .ValueOrThrow();
        response->set_value(ToProto(result));

        MaybeTouchCurrentNode(TYPathProxy::List, context);
        // Should not throw after this point.

        context->Reply();
    }
};

////////////////////////////////////////////////////////////////////////////////

class TUnreachableNodeProxy
    : public TNodeProxyBase
{
public:
    TUnreachableNodeProxy(
        IBootstrap* bootstrap,
        TSequoiaSessionPtr session,
        TNodeId id)
        : TNodeProxyBase(bootstrap, std::move(session))
        , Id_(id)
    { }

private:
    const TNodeId Id_;

    DECLARE_YPATH_SERVICE_METHOD(NObjectClient::NProto, CheckPermission)
    {
        const auto& userName = request->user();
        auto permission = FromProto<EPermission>(request->permission());
        auto columns = request->has_columns()
            ? std::optional(FromProto<std::vector<std::string>>(request->columns().items()))
            : std::nullopt;
        auto vital = YT_OPTIONAL_FROM_PROTO(*request, vital, bool);
        bool ignoreSafeMode = request->ignore_safe_mode();
        context->AnnotateRequest()
            .With("User", userName)
            .With("Permission", permission)
            .With("Columns", columns)
            .With("Vital", vital)
            .With("IgnoreSafeMode", ignoreSafeMode);

        AbortSequoiaSessionForLaterForwardingToMaster({
            .EffectiveAcl = UnreachableNodeSerializedAcl,
        });
    }

    bool DoInvoke(const ISequoiaServiceContextPtr& context) override
    {
        context->AnnotateRequest(/*flush*/ false)
            .With("TargetObjectId", Id_)
            .WithFormat("Path", "%v/%v", Id_, GetRequestTargetYPath(context->GetRequestHeader()));

        DISPATCH_YPATH_SERVICE_METHOD(CheckPermission);
        THROW_ERROR_EXCEPTION(NYTree::EErrorCode::ResolveError, "No such object %v", Id_);
    }
};

////////////////////////////////////////////////////////////////////////////////

INodeProxyPtr CreateNodeProxy(
    IBootstrap* bootstrap,
    TSequoiaSessionPtr session,
    TSequoiaResolveResult resolveResult,
    std::vector<TResolvedPrerequisiteRevision> resolvedPrerequisiteRevisions)
{
    auto type = TypeFromId(resolveResult.Id);
    ValidateSupportedSequoiaType(type);

    if (type == EObjectType::Document) {
        return New<TDocumentNodeProxy>(
            bootstrap,
            std::move(session),
            std::move(resolveResult),
            std::move(resolvedPrerequisiteRevisions));
    } else if (type == EObjectType::Orchid) {
        return New<TOrchidNodeProxy>(
            bootstrap,
            std::move(session),
            std::move(resolveResult),
            std::move(resolvedPrerequisiteRevisions));
    } else if (IsSequoiaCompositeNodeType(type)) {
        return New<TMapLikeNodeProxy>(
            bootstrap,
            std::move(session),
            std::move(resolveResult),
            std::move(resolvedPrerequisiteRevisions));
    } else {
        return New<TNodeProxy>(
            bootstrap,
            std::move(session),
            std::move(resolveResult),
            std::move(resolvedPrerequisiteRevisions));
    }
}

INodeProxyPtr CreateUnreachableNodeProxy(
    IBootstrap* bootstrap,
    TSequoiaSessionPtr session,
    TUnreachableSequoiaResolveResult resolveResult)
{
    return New<TUnreachableNodeProxy>(bootstrap, std::move(session), resolveResult.Id);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressProxy
