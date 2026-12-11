#pragma once

#include "public.h"

#include <yt/yt/ytlib/sequoia_client/records/path_to_node_id.record.h>

#include <yt/yt/client/api/transaction_client.h>

namespace NYT::NCypressProxy {

////////////////////////////////////////////////////////////////////////////////

//! Starts Cypress proxy transaction which is just Sequoia transaction with some
//! reordering master actions and dyntable requests to make Cypress-related
//! operations a bit simplier.
/*!
 *  The order of master tx actions is following:
 *    1. CloneNode (it should happen before removal)
 *    2. DetachChild (it should happen before any AttachChild)
 *    3. RemoveNode
 *    4. CreateNode
 *    5. AttachChild (it should happen after CreateNode)
 *    6. SetNode
 *    7. MultisetAttributes
 *  The order of dyntable requests is following:
 *    1. DatalessLock
 *    2. Lock
 *    3. Delete (there are no cases when we want to write row and then delete it
                 under the same Sequoia tx)
      4. Write (the typical use case: delete old row and then write new one)
 */
// TODO(kvk1920): from now we could sort transaction actions in
// |TSequoiaSession| instead of Sequoia transaction internals. Move all action
// sorting to |TSequoiaSession| and get rid of this function.
TFuture<NSequoiaClient::ISequoiaTransactionPtr> StartCypressProxyTransaction(
    const NSequoiaClient::ISequoiaClientPtr& sequoiaClient,
    NSequoiaClient::ESequoiaTransactionType type,
    const NSequoiaClient::TSequoiaTransactionFeatures& features,
    const std::vector<NObjectClient::TTransactionId>& cypressPrerequisiteTransactionIds = {},
    const NApi::TTransactionStartOptions& options = {});

////////////////////////////////////////////////////////////////////////////////

//! Selects all records with path starting with #rootPath AND with tx_id
//! in #cypressTransactionIds. Supports pagination via #limit and #cursorPath.
TFuture<std::vector<NSequoiaClient::NRecords::TPathToNodeId>> SelectSubtree(
    const NSequoiaClient::ISequoiaTransactionPtr& transaction,
    const NSequoiaClient::TAbsolutePath& rootPath,
    TRange<NCypressClient::TTransactionId> cypressTransactionIds,
    std::optional<int> limit = {},
    std::optional<NSequoiaClient::TAbsolutePathBuf> cursorPath = {});

//! Creates chain of map-nodes under transaction #parentId.TransactionId.
//! Returns bottommost node ID (created or not).
/*!
 *  NB: In case of empty #nodeKeys this function just returns #parentId.
 */
NCypressClient::TNodeId CreateIntermediateMapNodes(
    const NSequoiaClient::TAbsolutePath& parentPath,
    NCypressClient::TVersionedNodeId parentId,
    TRange<std::string> nodeKeys,
    const NApi::TSuppressableAccessTrackingOptions& options,
    const NYTree::IAttributeDictionary* inheritedAttributes,
    const TProgenitorTransactionCache& progenitorTransactionCache,
    const NSequoiaClient::ISequoiaTransactionPtr& sequoiaTransaction);

//! Copies subtree.
/*!
 *  NB: All links in subtree have to be passed in this function via
 *  #subtreeLinks in order to copy their target paths.
 */
NCypressClient::TNodeId CopySubtree(
    const std::vector<TCypressNodeDescriptor>& sourceNodes,
    const NSequoiaClient::TAbsolutePath& sourceRootPath,
    const TNodeIdToConstAttributes& sourceInheritableAttributes,
    const NSequoiaClient::TAbsolutePath& destinationRootPath,
    NCypressClient::TNodeId destinationSubtreeParentId,
    const NYTree::IAttributeDictionary* destinationInheritedAttributes,
    NCypressClient::TTransactionId cypressTransactionId,
    const TCopyOptions& options,
    const THashMap<NCypressClient::TNodeId, NYPath::TYPath>& subtreeLinks,
    const TProgenitorTransactionCache& progenitorTransactionCache,
    const NSequoiaClient::ISequoiaTransactionPtr& transaction,
    std::vector<NCypressClient::TNodeId>* clonedNodeIds = nullptr);

//! Removes previously selected subtree. If root removal is requested then
//! #subtreeParent has to be provided (it's needed to detach removed root from
//! its parent).
void RemoveSelectedSubtree(
    const std::vector<TCypressNodeDescriptor>& nodesToRemove,
    const NSequoiaClient::ISequoiaTransactionPtr& transaction,
    NCypressClient::TTransactionId cypressTransactionId,
    const TProgenitorTransactionCache& progenitorTransactionCache,
    bool removeRoot = true,
    NCypressClient::TNodeId subtreeParentId = {},
    const NApi::TSuppressableAccessTrackingOptions& options = {});

//! Lookup ACDs in Sequoia table. Returns std::nullopt for missing records.
std::vector<std::optional<TAccessControlDescriptor>> FetchAcds(
    TRange<NCypressClient::TNodeId> nodeIds,
    const NSequoiaClient::ISequoiaTransactionPtr& transaction);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressProxy
