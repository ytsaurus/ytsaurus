#include "link_node_type_handler.h"

#include "config.h"
#include "cypress_manager.h"
#include "link_node.h"
#include "link_node_proxy.h"
#include "node_detail.h"
#include "private.h"
#include "shard.h"

#include <yt/yt/server/master/cell_master/bootstrap.h>

#include <yt/yt/server/master/object_server/path_resolver.h>

#include <yt/yt/server/master/sequoia_server/ground_update_queue_manager.h>

#include <yt/yt/ytlib/sequoia_client/helpers.h>

#include <yt/yt/ytlib/sequoia_client/records/path_to_node_id.record.h>
#include <yt/yt/ytlib/sequoia_client/records/node_id_to_path.record.h>

#include <yt/yt/client/table_client/row_buffer.h>

#include <yt/yt/core/ypath/helpers.h>

namespace NYT::NCypressServer {

using namespace NYTree;
using namespace NObjectClient;
using namespace NObjectServer;
using namespace NCellMaster;
using namespace NTransactionServer;
using namespace NSecurityServer;
using namespace NSequoiaClient;
using namespace NTableClient;

constinit const auto Logger = CypressServerLogger;

////////////////////////////////////////////////////////////////////////////////

bool ShouldMirrorCypressLink(TBootstrap* bootstrap, const TLinkNode* node)
{
    auto shard = node->GetTrunkNode()->GetShard();
    return shard &&
        (bootstrap->IsPrimaryMaster() || shard != bootstrap->GetCypressManager()->GetRootCypressShard());
}

void EnqueueCypressLinkResolveRows(TBootstrap* bootstrap, TLinkNode* node)
{
    const auto& path = node->ImmutableSequoiaProperties()->Path;
    auto transactionId = GetObjectId(node->GetTransaction());

    const auto& queueManager = bootstrap->GetGroundUpdateQueueManager();
    queueManager->EnqueueWrite(NRecords::TPathToNodeId{
        .Key = {.Path = MangleSequoiaPath(TRealPath(path)), .TransactionId = transactionId},
        .NodeId = node->GetId(),
    });
    queueManager->EnqueueWrite(NRecords::TNodeIdToPath{
        .Key = {.NodeId = node->GetId(), .TransactionId = transactionId},
        .Path = path,
        .TargetPath = node->GetTargetPath(),
    });
}

////////////////////////////////////////////////////////////////////////////////

class TLinkNodeTypeHandlerBase
    : public TCypressNodeTypeHandlerBase<TLinkNode>
{
protected:
    using TBase = TCypressNodeTypeHandlerBase<TLinkNode>;

    void ValidateTargetPath(const NYPath::TYPath& targetPath, const TCreateNodeContext& context);

public:
    using TBase::TBase;

    ENodeType GetNodeType() const override
    {
        return ENodeType::Entity;
    }

private:
    ICypressNodeProxyPtr DoGetProxy(
        TLinkNode* trunkNode,
        TTransaction* transaction) override
    {
        return CreateLinkNodeProxy(
            GetBootstrap(),
            &Metadata_,
            transaction,
            trunkNode);
    }

    void DoBranch(
        const TLinkNode* originatingNode,
        TLinkNode* branchedNode,
        const TLockRequest& lockRequest) override
    {
        TBase::DoBranch(originatingNode, branchedNode, lockRequest);

        branchedNode->SetTargetPath(originatingNode->GetTargetPath());
        branchedNode->SetUserLinks(originatingNode->GetUserLinks());
    }

    void DoClone(
        TLinkNode* sourceNode,
        TLinkNode* clonedTrunkNode,
        NYTree::IAttributeDictionary* inheritedAttributes,
        ICypressNodeFactory* factory,
        ENodeCloneMode mode,
        TAccount* account) override
    {
        TBase::DoClone(sourceNode, clonedTrunkNode, inheritedAttributes, factory, mode, account);

        clonedTrunkNode->SetTargetPath(sourceNode->GetTargetPath());
        clonedTrunkNode->SetUserLinks(sourceNode->GetUserLinks());
    }

    bool HasBranchedChangesImpl(
        TLinkNode* originatingNode,
        TLinkNode* branchedNode) override
    {
        if (TBase::HasBranchedChangesImpl(originatingNode, branchedNode)) {
            return true;
        }

        return branchedNode->GetTargetPath() != originatingNode->GetTargetPath() ||
            branchedNode->GetUserLinks() != originatingNode->GetUserLinks();
    }

    void DoSerializeNode(
        TLinkNode* node,
        TSerializeNodeContext* context) override
    {
        TBase::DoSerializeNode(node, context);

        using NYT::Save;
        Save(*context, node->GetTargetPath());
        if (node->GetType() == EObjectType::UserLink) {
            Save(*context, node->GetUserLinks());
        }
    }

    void DoMaterializeNode(
        TLinkNode* trunkNode,
        TMaterializeNodeContext* context) override
    {
        TBase::DoMaterializeNode(trunkNode, context);

        using NYT::Load;
        trunkNode->SetTargetPath(Load<NYTree::TYPath>(*context));
        if (trunkNode->GetType() == EObjectType::UserLink) {
            trunkNode->SetUserLinks(Load<std::string>(*context));
        }
    }
};

void TLinkNodeTypeHandlerBase::ValidateTargetPath(
    const NYPath::TYPath& originalTargetPath,
    const TCreateNodeContext& context)
{
    const auto& cypressManager = GetBootstrap()->GetCypressManager();
    auto originalLinkPath = cypressManager->GetNodePath(context.ServiceTrunkNode, context.Transaction) + context.UnresolvedPathSuffix;

    auto enableSymlinkCyclicityCheck = GetDynamicCypressManagerConfig()->EnableSymlinkCyclicityCheck;
    if (enableSymlinkCyclicityCheck) {
        //  Make sure originalLinkPath and originalTargetPath get resolved properly.
        auto* shard = context.Shard;
        auto linkPath = shard->MaybeRewritePath(originalLinkPath);
        auto targetPath = shard->MaybeRewritePath(originalTargetPath);

        static const std::string nullService;
        static const std::string nullMethod;

        auto getPayloadObject = [&] (TPathResolver::TResolveResult result) -> TCypressNode* {
            auto payload = std::get_if<TPathResolver::TLocalObjectPayload>(&result.Payload);
            if (payload) {
                return dynamic_cast<TCypressNode*>(payload->Object);
            }
            return nullptr;
        };

        // If original path is a symlink - a "&" should be added to avoid resolving it further.
        if (!linkPath.EndsWith("&")) {
            linkPath += "&";
        }

        TPathResolver linkPathResolver(GetBootstrap(), nullService, nullMethod, linkPath, context.Transaction);
        auto linkPathResolveResult = linkPathResolver.Resolve();

        TCypressNode* linkPathObject = getPayloadObject(linkPathResolveResult);

        NYPath::TYPath canonicalLinkPath;
        if (linkPathObject) {
            canonicalLinkPath = cypressManager->GetNodePath(linkPathObject->GetTrunkNode(), linkPathObject->GetTransaction());
            canonicalLinkPath += linkPathResolveResult.UnresolvedPathSuffix;

            // Since "&" was added before, we might need to remove it here.
            if (canonicalLinkPath.EndsWith("&")) {
                canonicalLinkPath.pop_back();
            }
        }

        auto incrementalResolveWithCheck = [&] (const NYPath::TYPath& pathToResolve, NYPath::TYPathBuf forbiddenPrefix) {
            auto currentResolvePath = pathToResolve;
            TPathResolverOptions options;

            // On the first iteration of the loop we need to stop on the first symlink we encounter,
            // on every consecutive pass the first symlink has to be ignored,
            // since it's going to be the symlink that was checked on the previous iteration.
            options.SymlinkEncounterCountLimit = 1;

            // Using this as a bootleg flag to see if we hit the end of the resolve loop.
            NYPath::TYPath previousResolvedPath;

            while (true) {
                // Resolving currentResolvePath before we hit the 1st symlink after it.
                // Ex.: Let's imagine that the path //tmp/node1/symlink1/node2/symlink2/symlink3/node3 is passed here.
                // 1st resolve: //tmp/node1/symlink1
                // 2nd resolve: //tmp/node1/symlink1/node2/symlink2
                // 3rd resolve: //tmp/node1/symlink1/node2/symlink2/symlink3
                // 4th resolve: //tmp/node1/symlink1/node2/symlink2/symlink3/node3
                // 5th resolve: //tmp/node1/symlink1/node2/symlink2/symlink3/node3
                // Resolve 4 and 5 returned the same object -> stop the resolve loop.

                // NB: "Exists" instead of nullMethod is used here because it produces a missing object payload
                // when the path starts with a foreign #object-id (while other methods throw "no such object").
                // TODO(shakurov): consider respecting TPathResolverOptions.EnablePartialResolve and producing
                // a missing object payload for other methods. This will require patching TNonexistingService
                // to support these methods.
                TPathResolver pathResolver(GetBootstrap(), nullService, "Exists", currentResolvePath, context.Transaction);
                auto pathResolveResult = pathResolver.Resolve(options);
                auto pathObject = getPayloadObject(pathResolveResult);
                // Patching resolve depth to make sure we don't go into an infinite loop.
                options.InitialResolveDepth = pathResolveResult.ResolveDepth;

                if (!pathObject) {
                    return true;
                }

                // Comparing resolved prefix to check if it matches the forbidden one.
                auto resolvedPrefix = cypressManager->GetNodePath(pathObject->GetTrunkNode(), pathObject->GetTransaction());
                if (resolvedPrefix == forbiddenPrefix) {
                    return false;
                }

                // Comparing previous resolved path and current resolved path.
                // This is the check that determines if the resolve loop is complete.
                auto currentResolvedPath = resolvedPrefix + pathResolveResult.UnresolvedPathSuffix;
                if (previousResolvedPath == currentResolvedPath) {
                    // One final check that yet non-existing path that is being created does not match the target path.
                    return currentResolvedPath != forbiddenPrefix;
                }

                previousResolvedPath = currentResolvedPath;

                // Patching currentResolvePath.
                // Ex.: After the first resolve the patch would look like this:
                // tmp/node1/symlink1/node2/symlink2/symlink3/node3 -> #<SYMLINK1_ID>/node2/symlink2/symlink3/node3
                // This allows resolver to skip verified parts of the path by going directly to the last checked node by id.
                auto resolvedTargetPathNodeId = pathObject->GetTrunkNode()->GetId();
                currentResolvePath = FromObjectId(resolvedTargetPathNodeId) + pathResolveResult.UnresolvedPathSuffix;

                // If pathObject is not a link - everything will work just fine, this option will just not be used by the resolver.
                // If pathObject is a link, first resolve over it should be ignored for us to go any deeper.
                options.SymlinkEncounterCountLimit = 2;
            }
        };

        if (!incrementalResolveWithCheck(targetPath, canonicalLinkPath)) {
            THROW_ERROR_EXCEPTION("Failed to create link: link is cyclic")
                .With("target_path", targetPath)
                .With("path", originalLinkPath);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

class TCypressLinkNodeTypeHandler
    : public TLinkNodeTypeHandlerBase
{
public:
    using TLinkNodeTypeHandlerBase::TLinkNodeTypeHandlerBase;

    EObjectType GetObjectType() const override
    {
        return EObjectType::Link;
    }

private:
    std::unique_ptr<TLinkNode> DoCreate(
        TVersionedNodeId id,
        const TCreateNodeContext& context) override
    {
        auto originalTargetPath = context.ExplicitAttributes->GetAndRemove<NYPath::TYPath>("target_path");
        ValidateTargetPath(originalTargetPath, context);

        auto implHolder = TBase::DoCreate(id, context);
        implHolder->SetTargetPath(originalTargetPath);

        YT_TLOG_DEBUG("Link created")
            .With("LinkId", id)
            .With("TargetPath", originalTargetPath);

        return implHolder;
    }

    void UpdateGroundUpdateQueueManagerSequenceNumber(TLinkNode* node)
    {
        const auto& queueManager = GetBootstrap()->GetGroundUpdateQueueManager();
        const auto& cypressManager = GetBootstrap()->GetCypressManager();

        auto lastRecordSequenceNumber = queueManager->GetLastRecordSequenceNumber(EGroundUpdateQueue::Sequoia);
        cypressManager->UpdateGroundUpdateQueueManagerSequenceNumber(node, lastRecordSequenceNumber);

        // Make sure it is correct if node is a branch.

        // We update sequence number for parent to ensure it returns correct child count.
        if (auto parent = node->GetParent()) {
            cypressManager->UpdateGroundUpdateQueueManagerSequenceNumber(parent, lastRecordSequenceNumber);
        }
    }

    void DoSetReachable(TLinkNode* node) override
    {
        TBase::DoSetReachable(node);

        if (!ShouldMirrorCypressLink(GetBootstrap(), node)) {
            return;
        }

        const auto& cypressManager = GetBootstrap()->GetCypressManager();
        auto pathRootType = EPathRootType::Other;
        // TODO(danilalexeev): YT-20675. Forbid the usage of '\0' in YPath.
        auto linkPath = cypressManager->GetNodePath(
            node->GetTrunkNode(),
            node->GetTransaction(),
            &pathRootType);
        if (pathRootType == EPathRootType::Other) [[unlikely]] {
            YT_TLOG_ALERT("Attempted to set a dangling link node reachable")
                .With("NodeId", node->GetVersionedId());
            return;
        }

        YT_VERIFY(!node->ImmutableSequoiaProperties());
        // NB (kvk1920): This |ParentId| shouldn't be used for non-Sequoia
        // nodes so it's OK (I hope).
        node->ImmutableSequoiaProperties() = std::make_unique<TCypressNode::TImmutableSequoiaProperties>(
            NYPath::DirNameAndBaseName(linkPath).second,
            linkPath,
            node->GetParent()->GetId());

        EnqueueCypressLinkResolveRows(GetBootstrap(), node);
        UpdateGroundUpdateQueueManagerSequenceNumber(node);

        YT_TLOG_DEBUG("Link is reachable")
            .With("LinkId", node->GetVersionedId())
            .With("LinkPath", linkPath);
    }

    void DoSetUnreachable(TLinkNode* node) override
    {
        TBase::DoSetUnreachable(node);

        if (!node->ImmutableSequoiaProperties() || !ShouldMirrorCypressLink(GetBootstrap(), node)) {
            return;
        }

        const auto& path = node->ImmutableSequoiaProperties()->Path;
        auto transactionId = GetObjectId(node->GetTransaction());

        const auto& queueManager = GetBootstrap()->GetGroundUpdateQueueManager();
        queueManager->EnqueueDelete(NRecords::TPathToNodeIdKey{
            .Path = MangleSequoiaPath(TRealPath(path)),
            .TransactionId = transactionId,
        });
        queueManager->EnqueueDelete(NRecords::TNodeIdToPathKey{
            .NodeId = node->GetId(),
            .TransactionId = transactionId,
        });

        UpdateGroundUpdateQueueManagerSequenceNumber(node);

        YT_TLOG_DEBUG("Link is unreachable")
            .With("LinkId", node->GetVersionedId())
            .With("LinkPath", path);
    }
};

class TSequoiaLinkNodeTypeHandler
    : public TLinkNodeTypeHandlerBase
{
public:
    using TLinkNodeTypeHandlerBase::TLinkNodeTypeHandlerBase;

    EObjectType GetObjectType() const override
    {
        return EObjectType::SequoiaLink;
    }

private:
    std::unique_ptr<TLinkNode> DoCreate(
        TVersionedNodeId id,
        const TCreateNodeContext& context) override
    {
        auto implHolder = TBase::DoCreate(id, context);

        auto originalTargetPath = context.ExplicitAttributes->GetAndRemove<NYPath::TYPath>("target_path");
        implHolder->SetTargetPath(originalTargetPath);

        YT_TLOG_DEBUG("Sequoia link created")
            .With("LinkId", id)
            .With("TargetPath", originalTargetPath);

        return implHolder;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TUserLinkNodeTypeHandler
    : public TLinkNodeTypeHandlerBase
{
public:
    using TLinkNodeTypeHandlerBase::TLinkNodeTypeHandlerBase;

    EObjectType GetObjectType() const override
    {
        return EObjectType::UserLink;
    }

private:
    std::unique_ptr<TLinkNode> DoCreate(
        TVersionedNodeId id,
        const TCreateNodeContext& context) override
    {
        auto userLinks = context.ExplicitAttributes->GetAndRemove<std::string>("user_links");
        if (userLinks.empty()) {
            THROW_ERROR_EXCEPTION("User link selector must not be empty");
        }

        auto targetPath = context.ExplicitAttributes->GetAndRemove<NYPath::TYPath>("target_path");
        if (targetPath.empty()) {
            THROW_ERROR_EXCEPTION("User link target path must not be empty");
        }

        ValidateTargetPath(targetPath, context);

        auto implHolder = TBase::DoCreate(id, context);
        implHolder->SetUserLinks(std::move(userLinks));
        implHolder->SetTargetPath(std::move(targetPath));
        return implHolder;
    }
};

////////////////////////////////////////////////////////////////////////////////

INodeTypeHandlerPtr CreateLinkNodeTypeHandler(TBootstrap* bootstrap, ELinkType type)
{
    switch (type) {
        case ELinkType::Cypress:
            return New<TCypressLinkNodeTypeHandler>(bootstrap);
        case ELinkType::Sequoia:
            return New<TSequoiaLinkNodeTypeHandler>(bootstrap);
        case ELinkType::User:
            return New<TUserLinkNodeTypeHandler>(bootstrap);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressServer
