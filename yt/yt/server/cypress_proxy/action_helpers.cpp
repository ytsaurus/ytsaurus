#include "action_helpers.h"

#include "actions.h"
#include "helpers.h"
#include "private.h"

#include <yt/yt/server/lib/misc/interned_attributes.h>

#include <yt/yt/ytlib/cypress_server/proto/sequoia_actions.pb.h>

#include <yt/yt/ytlib/sequoia_client/client.h>
#include <yt/yt/ytlib/sequoia_client/transaction.h>

#include <yt/yt/ytlib/sequoia_client/records/acls.record.h>
#include <yt/yt/ytlib/sequoia_client/records/node_id_to_path.record.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/tablet_client/public.h>

#include <library/cpp/iterator/zip.h>

namespace NYT::NCypressProxy {

using namespace NApi;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NObjectClient;
using namespace NRpc;
using namespace NSecurityClient;
using namespace NSequoiaClient;
using namespace NYPath;

using NYTree::IAttributeDictionary;
using NYTree::IConstAttributeDictionaryPtr;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TSequoiaTransactionActionSequencer
    : public ISequoiaTransactionActionSequencer
{
    int GetActionPriority(TStringBuf actionType) const override
    {
        #define HANDLE_ACTION_TYPE(TAction, priority) \
            if (actionType == NCypressServer::NProto::TAction::GetDescriptor()->full_name()) { \
                return priority; \
            }

        HANDLE_ACTION_TYPE(TReqValidatePrerequisiteRevisions, 100)
        HANDLE_ACTION_TYPE(TReqCloneNode, 200)
        HANDLE_ACTION_TYPE(TReqDetachChild, 300)
        HANDLE_ACTION_TYPE(TReqRemoveNode, 400)
        HANDLE_ACTION_TYPE(TReqCreateNode, 500)
        HANDLE_ACTION_TYPE(TReqFinishNodeMaterialization, 600)
        HANDLE_ACTION_TYPE(TReqAttachChild, 700)
        HANDLE_ACTION_TYPE(TReqSetNode, 800)
        HANDLE_ACTION_TYPE(TReqMultisetAttributes, 900)
        HANDLE_ACTION_TYPE(TReqRemoveNodeAttribute, 1000)
        HANDLE_ACTION_TYPE(TReqExplicitlyLockNode, 1100)
        HANDLE_ACTION_TYPE(TReqImplicitlyLockNode, 1100)

        #undef HANDLE_ACTION_TYPE

        YT_ABORT();
    }
};

static const TSequoiaTransactionActionSequencer TransactionActionSequencer;

static const TSequoiaTransactionOptions SequoiaTransactionOptionsTemplate = {
    .TransactionActionSequencer = &TransactionActionSequencer,
    .RequestPriorities = TSequoiaTransactionRequestPriorities{
        .DatalessLockRow = 100,
        .LockRow = 200,
        .WriteRow = 400,
        .DeleteRow = 300,
    },
    .SequenceTabletCommitSessions = true,
};

TErrorOr<std::vector<NRecords::TPathToNodeId>> WrapSelectSubtreeError(
    const TAbsolutePath& rootPath,
    TErrorOr<std::vector<NRecords::TPathToNodeId>>&& result)
{
    if (result.IsOK() || !result.FindMatching(NTabletClient::EErrorCode::QueryOutputRowCountLimitExceeded)) {
        return std::move(result);
    }

    return TError(
        NSequoiaClient::EErrorCode::SequoiaSubtreeTooLarge,
        "Sequoia subtree %v is too large to process in a single request",
        rootPath)
        .With(TError(std::move(result)));
}

} // namespace

TFuture<ISequoiaTransactionPtr> StartCypressProxyTransaction(
    const ISequoiaClientPtr& sequoiaClient,
    ESequoiaTransactionType type,
    const NSequoiaClient::TSequoiaTransactionFeatures& features,
    const std::vector<TTransactionId>& cypressPrerequisiteTransactionIds,
    const TTransactionStartOptions& options)
{
    auto sequoiaTransactionOptions = SequoiaTransactionOptionsTemplate;
    sequoiaTransactionOptions.CypressPrerequisiteTransactionIds = cypressPrerequisiteTransactionIds;
    sequoiaTransactionOptions.Features = features;
    sequoiaTransactionOptions.RetrySequoiaRetriableErrors = false;
    return sequoiaClient->StartTransaction(type, options, std::move(sequoiaTransactionOptions));
}

////////////////////////////////////////////////////////////////////////////////

TFuture<std::vector<NRecords::TPathToNodeId>> SelectSubtree(
    const ISequoiaTransactionPtr& transaction,
    const TAbsolutePath& rootPath,
    TRange<TTransactionId> cypressTransactionIds,
    std::optional<int> limit,
    std::optional<TAbsolutePathBuf> cursorPath)
{
    // NB: #cypressTransactionIds must contain at least 0-0-0-0 ("trunk")
    // transaction.
    YT_VERIFY(!cypressTransactionIds.Empty());
    auto mangledPath = rootPath.ToMangledSequoiaPath();
    auto whereConjuncts = std::vector<std::string>{
        Format("is_prefix(%Qv, path)", mangledPath),
        BuildMultipleTransactionSelectCondition(cypressTransactionIds),
    };
    if (cursorPath) {
        whereConjuncts.push_back(
            Format("path >= %Qv", cursorPath->ToMangledSequoiaPath()));
    }
    return transaction->SelectRows<NRecords::TPathToNodeId>({
        .WhereConjuncts = std::move(whereConjuncts),
        .OrderBy = {"path"},
        .Limit = limit,
    })
        .AsUnique()
        .Apply(BIND(&WrapSelectSubtreeError, rootPath));
}

TNodeId CreateIntermediateMapNodes(
    const TAbsolutePath& parentPath,
    TVersionedNodeId parentId,
    TRange<std::string> nodeKeys,
    const TSuppressableAccessTrackingOptions& options,
    const IAttributeDictionary* inheritedAttributes,
    const TProgenitorTransactionCache& progenitorTransactionCache,
    const ISequoiaTransactionPtr& sequoiaTransaction)
{
    auto currentNodePath = parentPath;
    auto currentNodeId = parentId.ObjectId;
    auto currentTransactionId = parentId.TransactionId;

    for (int index = 0; index < std::ssize(nodeKeys); ++index) {
        const auto& newNodeKey = nodeKeys[index];
        currentNodePath.Append(newNodeKey);
        auto newNodeId = sequoiaTransaction->GenerateObjectId(EObjectType::SequoiaMapNode);

        CreateNode(
            {newNodeId, currentTransactionId},
            currentNodeId,
            currentNodePath,
            /*explicitAttributes*/ nullptr,
            inheritedAttributes,
            progenitorTransactionCache,
            sequoiaTransaction);
        AttachChild(
            {currentNodeId, currentTransactionId},
            newNodeId,
            newNodeKey,
            options,
            progenitorTransactionCache,
            sequoiaTransaction);
        currentNodeId = newNodeId;
    }

    return currentNodeId;
}

TNodeId CopySubtree(
    const std::vector<TCypressNodeDescriptor>& sourceNodes,
    const TAbsolutePath& sourceRootPath,
    const TNodeIdToConstAttributes& sourceInheritableAttributes,
    const TAbsolutePath& destinationRootPath,
    TNodeId destinationSubtreeParentId,
    const IAttributeDictionary* destinationInheritedAttributes,
    TTransactionId cypressTransactionId,
    const TCopyOptions& options,
    const THashMap<TNodeId, TYPath>& subtreeLinks,
    const TProgenitorTransactionCache& progenitorTransactionCache,
    const ISequoiaTransactionPtr& transaction,
    std::vector<TNodeId>* clonedNodeIds)
{
    // Node must be placed ahead of its children.
    YT_ASSERT(IsSortedBy(sourceNodes, [] (const auto& node) {
        return node.Path.ToMangledSequoiaPath();
    }));
    YT_VERIFY(!sourceNodes.empty());
    YT_VERIFY(sourceNodes.front().Path == sourceRootPath);

    if (clonedNodeIds) {
        clonedNodeIds->reserve(sourceNodes.size());
    }

    // The live source may change before prepare, so count children in the selected subtree.
    THashMap<TAbsolutePathBuf, int> childCountBySourcePath;
    for (int index = 1; index < std::ssize(sourceNodes); ++index) {
        ++childCountBySourcePath[sourceNodes[index].Path.GetDirPath()];
    }

    THashMap<TAbsolutePath, TNodeId> createdNodePathToId;
    createdNodePathToId.reserve(sourceNodes.size());

    TInheritedAttributesCalculator attributeCalculator;
    attributeCalculator.ChangeNode(destinationRootPath.GetDirPath(), destinationInheritedAttributes);

    std::vector<std::string> blacklistedInheritableAttributes;
    if (!options.PreserveAccount) {
        blacklistedInheritableAttributes.push_back(NServer::EInternedAttributeKey::Account.Unintern());
    }

    for (const auto& sourceNode : sourceNodes) {
        TAbsolutePath destinationPath(sourceNode.Path);
        destinationPath.UnsafeMutableUnderlying()->replace(
            0,
            sourceRootPath.Underlying().size(),
            destinationRootPath.Underlying());

        attributeCalculator.ChangeNode(
            destinationPath,
            GetOrCrash(sourceInheritableAttributes, sourceNode.Id).Get(),
            blacklistedInheritableAttributes);

        NRecords::TNodeIdToPath sourceRecord{
            .Key = {.NodeId = sourceNode.Id},
            .Path = sourceNode.Path.ToRealPath().Underlying(),
        };

        if (IsLinkType(TypeFromId(sourceNode.Id))) {
            sourceRecord.TargetPath = GetOrCrash(subtreeLinks, sourceNode.Id);
        }

        auto destinationParentId = sourceNode.Path == sourceRootPath
            ? destinationSubtreeParentId
            : GetOrCrash(createdNodePathToId, destinationPath.GetDirPath());

        auto clonedNodeId = CopyNode(
            sourceRecord,
            destinationPath,
            destinationParentId,
            GetOrDefault(childCountBySourcePath, sourceNode.Path),
            cypressTransactionId,
            options,
            attributeCalculator.GetParentInheritedAttributes().Get(),
            progenitorTransactionCache,
            transaction);
        createdNodePathToId.emplace(destinationPath, clonedNodeId);

        if (clonedNodeIds) {
            clonedNodeIds->push_back(clonedNodeId);
        }

        AttachChild(
            {destinationParentId, cypressTransactionId},
            clonedNodeId,
            destinationPath.GetBaseName(),
            /*options*/ {},
            progenitorTransactionCache,
            transaction);
    }

    return GetOrCrash(createdNodePathToId, destinationRootPath);
}

void RemoveSelectedSubtree(
    const std::vector<TCypressNodeDescriptor>& subtreeNodes,
    const ISequoiaTransactionPtr& transaction,
    TTransactionId cypressTransactionId,
    const TProgenitorTransactionCache& progenitorTransactionCache,
    bool removeRoot,
    TNodeId subtreeParentId,
    const TSuppressableAccessTrackingOptions& options)
{
    YT_VERIFY(!subtreeNodes.empty());
    // For root removal we need to know its parent (excluding scion removal).
    YT_VERIFY(
        !removeRoot ||
        subtreeParentId ||
        TypeFromId(subtreeNodes.front().Id) == EObjectType::Scion);

    THashMap<TAbsolutePath, TNodeId> pathToNodeId;
    pathToNodeId.reserve(subtreeNodes.size());
    for (const auto& node : subtreeNodes) {
        pathToNodeId[node.Path] = node.Id;
    }

    for (auto nodeIt = subtreeNodes.begin() + (removeRoot ? 0 : 1); nodeIt < subtreeNodes.end(); ++nodeIt) {
        RemoveNode(
            {nodeIt->Id, cypressTransactionId},
            nodeIt->Path,
            progenitorTransactionCache,
            transaction);
    }

    for (auto it = subtreeNodes.rbegin(); it < subtreeNodes.rend(); ++it) {
        if (auto parentIt = pathToNodeId.find(it->Path.GetDirPath())) {
            DetachChild(
                {parentIt->second, cypressTransactionId},
                it->Path.GetBaseName(),
                options,
                progenitorTransactionCache,
                transaction);
        }
    }

    auto rootType = TypeFromId(subtreeNodes.front().Id);
    if (!removeRoot || rootType == EObjectType::Scion) {
        return;
    }

    TAbsolutePath subtreeRootPath(subtreeNodes.front().Path);
    DetachChild(
        {subtreeParentId, cypressTransactionId},
        subtreeRootPath.GetBaseName(),
        options,
        progenitorTransactionCache,
        transaction);
}

std::vector<std::optional<TAccessControlDescriptor>> FetchAcds(
    TRange<TNodeId> nodeIds,
    const ISequoiaTransactionPtr& transaction)
{
    auto keys = std::vector<NRecords::TAclsKey>(nodeIds.begin(), nodeIds.end());
    auto rows = WaitFor(transaction->LookupRows(keys))
        .ValueOrThrow();

    std::vector<std::optional<TAccessControlDescriptor>> result;
    result.reserve(rows.size());

    for (const auto& [key, row] : Zip(keys, rows)) {
        if (!row.has_value()) {
            result.emplace_back();
            continue;
        }

        result.push_back(TAccessControlDescriptor{
            .NodeId = row->Key.NodeId,
            .Acl = ConvertTo<TSerializableAccessControlList>(row->Acl),
            .Inherit = row->Inherit,
        });
    }

    YT_VERIFY(ssize(keys) == ssize(result));

    return result;
}


////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressProxy
