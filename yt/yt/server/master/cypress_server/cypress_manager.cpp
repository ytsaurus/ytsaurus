#include "cypress_manager.h"

#include "access_control_object_namespace_type_handler.h"
#include "access_control_object_type_handler.h"
#include "access_tracker.h"
#include "config.h"
#include "cypress_integration.h"
#include "cypress_traverser.h"
#include "document_node_type_handler.h"
#include "expiration_tracker.h"
#include "grafting_manager.h"
#include "helpers.h"
#include "link_node.h"
#include "link_node_type_handler.h"
#include "lock_proxy.h"
#include "node_proxy_detail.h"
#include "portal_entrance_node.h"
#include "portal_entrance_type_handler.h"
#include "portal_exit_node.h"
#include "portal_exit_type_handler.h"
#include "portal_manager.h"
#include "portal_node_map_type_handler.h"
#include "private.h"
#include "resolve_cache.h"
#include "rootstock_map_type_handler.h"
#include "rootstock_node.h"
#include "rootstock_type_handler.h"
#include "scion_map_type_handler.h"
#include "scion_type_handler.h"
#include "shard_map_type_handler.h"
#include "shard_type_handler.h"
#include "shard.h"
// COMPAT(babenko): drop
#include "virtual.h"

#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/cypress_integration.h>
#include <yt/yt/server/master/cell_master/hydra_facade.h>
#include <yt/yt/server/master/cell_master/multicell_manager.h>

#include <yt/yt/server/master/cell_server/cell_map_type_handler.h>
#include <yt/yt/server/master/cell_server/cypress_integration.h>

#include <yt/yt/server/master/chunk_server/chunk_manager.h>
#include <yt/yt/server/master/chunk_server/cypress_integration.h>

#include <yt/yt/server/master/cypress_server/proto/cypress_manager.pb.h>

#include <yt/yt/server/master/file_server/file_node_type_handler.h>

#include <yt/yt/server/master/journal_server/journal_node_type_handler.h>

#include <yt/yt/server/master/maintenance_tracker_server/cluster_proxy_node_type_handler.h>

#include <yt/yt/server/master/node_tracker_server/cypress_integration.h>

#include <yt/yt/server/master/object_server/cypress_integration.h>
#include <yt/yt/server/master/object_server/garbage_collector.h>
#include <yt/yt/server/master/object_server/helpers.h>
#include <yt/yt/server/master/object_server/object_detail.h>
#include <yt/yt/server/master/object_server/sys_node_type_handler.h>
#include <yt/yt/server/master/object_server/type_handler_detail.h>

#include <yt/yt/server/master/object_server/proto/object_manager.pb.h>

#include <yt/yt/server/master/orchid_server/cypress_integration.h>

#include <yt/yt/server/master/plugin_server/plugin_manager.h>
#include <yt/yt/server/master/plugin_server/plugin_node.h>
#include <yt/yt/server/master/plugin_server/plugin_node_type_handler.h>

#include <yt/yt/server/master/scheduler_pool_server/cypress_integration.h>

#include <yt/yt/server/master/security_server/access_log.h>
#include <yt/yt/server/master/security_server/account.h>
#include <yt/yt/server/master/security_server/cypress_integration.h>
#include <yt/yt/server/master/security_server/group.h>
#include <yt/yt/server/master/security_server/security_manager.h>
#include <yt/yt/server/master/security_server/user.h>

#include <yt/yt/server/master/sequoia_server/config.h>
#include <yt/yt/server/master/sequoia_server/context.h>
#include <yt/yt/server/master/sequoia_server/prelock_tracker.h>

#include <yt/yt/server/master/table_server/cypress_integration.h>
#include <yt/yt/server/master/table_server/master_table_schema.h>
#include <yt/yt/server/master/table_server/replicated_table_node.h>
#include <yt/yt/server/master/table_server/replicated_table_node_type_handler.h>
#include <yt/yt/server/master/table_server/secondary_index.h>
#include <yt/yt/server/master/table_server/table_manager.h>
#include <yt/yt/server/master/table_server/table_node.h>
#include <yt/yt/server/master/table_server/table_node_type_handler.h>

#include <yt/yt/server/master/tablet_server/cypress_integration.h>
#include <yt/yt/server/master/tablet_server/hunk_storage_node.h>
#include <yt/yt/server/master/tablet_server/hunk_storage_node_type_handler.h>
// COMPAT(shakurov)
#include <yt/yt/server/master/tablet_server/tablet_manager.h>

#include <yt/yt/server/master/transaction_server/cypress_integration.h>

#include <yt/yt/server/lib/cellar_agent/helpers.h>

#include <yt/yt/server/lib/hydra/hydra_context.h>
#include <yt/yt/server/lib/hydra/mutation.h>

#include <yt/yt/server/lib/misc/interned_attributes.h>

#include <yt/yt/server/lib/security_server/helpers.h>

#include <yt/yt/server/lib/sequoia/helpers.h>

#include <yt/yt/ytlib/api/native/proto/transaction_actions.pb.h>

#include <yt/yt/ytlib/cypress_client/proto/cypress_ypath.pb.h>
#include <yt/yt/ytlib/cypress_client/cypress_ypath_proxy.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/ytlib/transaction_client/helpers.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/chunk_client/data_statistics.h>

#include <yt/yt/core/actions/callback.h>

#include <yt/yt/core/misc/sync_expiring_cache.h>

#include <yt/yt/core/ytree/ephemeral_node_factory.h>
#include <yt/yt/core/ytree/ypath_detail.h>

#include <yt/yt/core/ypath/helpers.h>
#include <yt/yt/core/ypath/token.h>
#include <yt/yt/core/ypath/tokenizer.h>

#include <library/cpp/yt/compact_containers/compact_set.h>
#include <library/cpp/yt/compact_containers/compact_queue.h>

#include <library/cpp/yt/misc/variant.h>

#include <util/generic/algorithm.h>

namespace NYT::NCypressServer {

using namespace NBus;
using namespace NCellarClient;
using namespace NCellMaster;
using namespace NCellServer;
using namespace NChunkServer;
using namespace NCypressClient::NProto;
using namespace NFileServer;
using namespace NHydra;
using namespace NJournalServer;
using namespace NMaintenanceTrackerServer;
using namespace NNodeTrackerServer;
using namespace NObjectClient;
using namespace NObjectClient::NProto;
using namespace NObjectServer;
using namespace NOrchidServer;
using namespace NPluginServer;
using namespace NRpc;
using namespace NSecurityClient;
using namespace NSecurityServer;
using namespace NSequoiaClient;
using namespace NSequoiaServer;
using namespace NTableClient;
using namespace NTableServer;
using namespace NSchedulerPoolServer;
using namespace NTabletServer;
using namespace NTransactionServer;
using namespace NTransactionSupervisor;
using namespace NYPath;
using namespace NYson;
using namespace NYTree;
using namespace NServer;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = CypressServerLogger;
static const INodeTypeHandlerPtr NullTypeHandler;

////////////////////////////////////////////////////////////////////////////////

class TCypressManager;

DEFINE_ENUM(ELockCheckResult,
    (Inconclusive)
    (Conflict)
    (OK)
);

////////////////////////////////////////////////////////////////////////////////

class TNodeFactory
    : public TTransactionalNodeFactoryBase
    , public ICypressNodeFactory
{
public:
    TNodeFactory(
        TBootstrap* bootstrap,
        TCypressShard* shard,
        TTransaction* transaction,
        TAccount* account,
        const TNodeFactoryOptions& options,
        TCypressNode* serviceTrunkNode,
        TYPath unresolvedPathSuffix)
        : Bootstrap_(bootstrap)
        , Shard_(shard)
        , Transaction_(transaction)
        , Account_(account)
        , Options_(options)
        , ServiceTrunkNode_(serviceTrunkNode)
        , UnresolvedPathSuffix_(std::move(unresolvedPathSuffix))
    {
        YT_VERIFY(Bootstrap_);
        YT_VERIFY(Account_ || options.PreserveAccount);
    }

    ~TNodeFactory() override
    {
        RollbackIfNeeded();
    }

    void Commit() noexcept override
    {
        TTransactionalNodeFactoryBase::Commit();

        const auto& portalManager = Bootstrap_->GetPortalManager();
        for (const auto& entrance : CreatedPortalEntrances_) {
            portalManager->RegisterEntranceNode(
                entrance.Node,
                *entrance.InheritedAttributes,
                *entrance.ExplicitAttributes);
        }

        const auto& graftingManager = Bootstrap_->GetGraftingManager();
        for (const auto& rootstock : CreatedRootstocks_) {
            graftingManager->OnRootstockCreated(
                rootstock.Node,
                *rootstock.InheritedAttributes,
                *rootstock.ExplicitAttributes);
        }

        CloneIndices();

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        for (const auto& clone : ClonedExternalNodes_) {
            NProto::TReqCloneForeignNode protoRequest;
            ToProto(protoRequest.mutable_source_node_id(), clone.SourceNodeId.ObjectId);
            if (clone.SchemaIdHint) {
                ToProto(protoRequest.mutable_schema_id_hint(), clone.SchemaIdHint);
            }
            if (clone.SourceNodeId.TransactionId) {
                ToProto(protoRequest.mutable_source_transaction_id(), clone.SourceNodeId.TransactionId);
            }
            ToProto(protoRequest.mutable_cloned_node_id(), clone.ClonedNodeId.ObjectId);
            if (clone.ClonedNodeId.TransactionId) {
                ToProto(protoRequest.mutable_cloned_transaction_id(), clone.ClonedNodeId.TransactionId);
            }
            protoRequest.set_mode(ToProto(clone.Mode));
            ToProto(protoRequest.mutable_account_id(), clone.CloneAccountId);
            protoRequest.set_native_content_revision(ToProto(clone.NativeContentRevision));
            ToProto(protoRequest.mutable_inherited_node_attributes(), *clone.ReplicationInheritedAttributes);
            multicellManager->PostToMaster(protoRequest, clone.ExternalCellTag);
        }

        for (const auto& externalNode : CreatedExternalNodes_) {
            NProto::TReqCreateForeignNode protoRequest;
            ToProto(protoRequest.mutable_node_id(), externalNode.NodeId.ObjectId);
            if (externalNode.NodeId.TransactionId) {
                ToProto(protoRequest.mutable_transaction_id(), externalNode.NodeId.TransactionId);
            }
            protoRequest.set_type(ToProto(externalNode.NodeType));
            ToProto(protoRequest.mutable_explicit_node_attributes(), *externalNode.ReplicationExplicitAttributes);
            ToProto(protoRequest.mutable_inherited_node_attributes(), *externalNode.ReplicationInheritedAttributes);
            ToProto(protoRequest.mutable_account_id(), externalNode.AccountId);
            protoRequest.set_native_content_revision(ToProto(externalNode.NativeContentRevision));
            multicellManager->PostToMaster(protoRequest, externalNode.ExternalCellTag);
        }

        for (const auto& externalObject : CreatedExternalObjects_) {
            NObjectServer::NProto::TReqCreateForeignObject replicationRequest;
            ToProto(replicationRequest.mutable_object_id(), externalObject.ObjectId);
            replicationRequest.set_type(ToProto(externalObject.ObjectType));
            ToProto(replicationRequest.mutable_object_attributes(), *externalObject.Attributes);
            multicellManager->PostToMasters(replicationRequest, externalObject.ExternalCellTags);
        }

        // It's OK to unref nodes here, because nodes also have ref from the parent node or
        // from the branched node in case of transactions and MaterializeNode.
        ReleaseStagedObjects();

        for (auto* node : CreatedNodes_) {
            YT_VERIFY(IsObjectAlive(node));
        }
    }

    void Rollback() noexcept override
    {
        TTransactionalNodeFactoryBase::Rollback();

        // Clone events are queued before attachment; undo them in reverse creation order.
        for (auto it = CreatedNodes_.rbegin(); it != CreatedNodes_.rend(); ++it) {
            auto* node = *it;
            if (node->GetType() == EObjectType::Plugin && !node->GetReachable()) {
                Bootstrap_->GetPluginManager()->RollbackLastClone(node->As<TPluginNode>());
            }
        }

        ReleaseStagedObjects();
    }

    IStringNodePtr CreateString() override
    {
        return CreateNode(EObjectType::StringNode)->AsString();
    }

    IInt64NodePtr CreateInt64() override
    {
        return CreateNode(EObjectType::Int64Node)->AsInt64();
    }

    IUint64NodePtr CreateUint64() override
    {
        return CreateNode(EObjectType::Uint64Node)->AsUint64();
    }

    IDoubleNodePtr CreateDouble() override
    {
        return CreateNode(EObjectType::DoubleNode)->AsDouble();
    }

    IBooleanNodePtr CreateBoolean() override
    {
        return CreateNode(EObjectType::BooleanNode)->AsBoolean();
    }

    IMapNodePtr CreateMap() override
    {
        return CreateNode(EObjectType::MapNode)->AsMap();
    }

    IListNodePtr CreateList() override
    {
        THROW_ERROR_EXCEPTION("List nodes cannot be created inside Cypress");
    }

    IEntityNodePtr CreateEntity() override
    {
        THROW_ERROR_EXCEPTION("Entity nodes cannot be created inside Cypress");
    }

    NTransactionServer::TTransaction* GetTransaction() const override
    {
        return Transaction_;
    }

    bool ShouldPreserveCreationTime() const override
    {
        return Options_.PreserveCreationTime;
    }

    bool ShouldPreserveModificationTime() const override
    {
        return Options_.PreserveModificationTime;
    }

    bool ShouldPreserveExpirationTime() const override
    {
        return Options_.PreserveExpirationTime;
    }

    bool ShouldPreserveExpirationTimeout() const override
    {
        return Options_.PreserveExpirationTimeout;
    }

    bool ShouldPreserveOwner() const override
    {
        return Options_.PreserveOwner;
    }

    bool ShouldPreserveAcl(ENodeCloneMode cloneMode) const override
    {
        // COMPAT(koloshmet)
        const auto& config = Bootstrap_->GetConfigManager()->GetConfig()->CypressManager;
        auto preserveAclDuringMove = cloneMode == ENodeCloneMode::Move && config->EnablePreserveAclDuringMove;

        return preserveAclDuringMove || Options_.PreserveAcl;
    }

    bool ShouldAllowSecondaryIndexAbandonment() const override
    {
        return Options_.AllowSecondaryIndexAbandonment;
    }

    TAccount* GetNewNodeAccount() const override
    {
        return Account_;
    }

    TAccount* GetClonedNodeAccount(TAccount* sourceAccount) const override
    {
        return Options_.PreserveAccount ? sourceAccount : Account_;
    }

    void ValidateClonedAccount(
        ENodeCloneMode mode,
        TAccount* sourceAccount,
        TClusterResources sourceResourceUsage,
        TAccount* clonedAccount) override
    {
        ValidateObjectActive(clonedAccount);

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        securityManager->ValidatePermission(clonedAccount, EPermission::Use);

        // Resource limit check must be suppressed when moving nodes
        // without altering the account.
        if (mode != ENodeCloneMode::Move || clonedAccount != sourceAccount) {
            TClusterResources resourceUsageIncrease;
            if (Options_.PessimisticQuotaCheck && clonedAccount != sourceAccount) {
                resourceUsageIncrease = std::move(sourceResourceUsage)
                    .SetTabletCount(0)
                    .SetTabletStaticMemory(0);
            } else {
                resourceUsageIncrease = TClusterResources()
                    .SetNodeCount(1)
                    .SetDetailedMasterMemory(EMasterMemoryType::Nodes, 1);
            }
            securityManager->ValidateResourceUsageIncrease(clonedAccount, resourceUsageIncrease);
        }
    }

    ICypressNodeProxyPtr CreateNode(
        EObjectType type,
        TNodeId hintId = NullObjectId,
        IAttributeDictionary* inheritedAttributes = nullptr,
        IAttributeDictionary* explicitAttributes = nullptr) override
    {
        const auto& cypressManager = Bootstrap_->GetCypressManager();
        const auto& handler = cypressManager->FindHandler(type);
        if (!handler) {
            THROW_ERROR_EXCEPTION("Unknown object type %Qlv",
                type);
        }

        if (None(handler->GetFlags() & ETypeFlags::Creatable)) {
            THROW_ERROR_EXCEPTION("Nodes of type %Qlv cannot be created explicitly",
                type);
        }

        IAttributeDictionaryPtr explicitAttributeHolder;
        if (!explicitAttributes) {
            explicitAttributeHolder = CreateEphemeralAttributes();
            explicitAttributes = explicitAttributeHolder.Get();
        }
        IAttributeDictionaryPtr inheritedAttributeHolder;
        if (!inheritedAttributes) {
            inheritedAttributeHolder = CreateEphemeralAttributes();
            inheritedAttributes = inheritedAttributeHolder.Get();
        }

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        auto* account = GetNewNodeAccount();
        securityManager->ValidatePermission(account, EPermission::Use);
        auto deltaResources = TClusterResources()
            .SetNodeCount(1)
            .SetDetailedMasterMemory(EMasterMemoryType::Nodes, 1);
        securityManager->ValidateResourceUsageIncrease(account, deltaResources);

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        auto currentCellRoles = multicellManager->GetMasterCellRoles(multicellManager->GetCellTag());

        bool isExternalizable = Any(handler->GetFlags() & ETypeFlags::Externalizable);
        bool isSequoiaNodeHost = Any(currentCellRoles & EMasterCellRoles::SequoiaNodeHost);
        bool isPortal = Shard_ && Shard_->GetRoot() && Shard_->GetRoot()->GetType() == EObjectType::PortalExit;
        bool isMulticell = !multicellManager->GetRegisteredMasterCellTags().empty();

        bool defaultExternal =
            isMulticell && isExternalizable &&
            (multicellManager->IsPrimaryMaster() || isPortal || isSequoiaNodeHost);
        ValidateCreateNonExternalNode(explicitAttributes);
        bool external = explicitAttributes->GetAndRemove<bool>("external", defaultExternal);

        const auto& dynamicConfig = GetDynamicConfig();
        double externalCellBias = explicitAttributes->GetAndRemove<double>("external_cell_bias", dynamicConfig->DefaultExternalCellBias);
        if (externalCellBias < 0.0 || externalCellBias > MaxExternalCellBias) {
            THROW_ERROR_EXCEPTION("\"external_cell_bias\" must be in range [0, %v]",
                MaxExternalCellBias);
        }

        auto optionalExternalCellTag = explicitAttributes->FindAndRemove<TCellTag>("external_cell_tag");

        auto externalCellTag = NotReplicatedCellTagSentinel;
        if (external) {
            if (None(handler->GetFlags() & ETypeFlags::Externalizable)) {
                THROW_ERROR_EXCEPTION("Type %Qlv is not externalizable",
                    handler->GetObjectType());
            }
            if (optionalExternalCellTag) {
                externalCellTag = *optionalExternalCellTag;
            } else {
                externalCellTag = multicellManager->PickSecondaryChunkHostCell(externalCellBias);
                if (externalCellTag == InvalidCellTag) {
                    if (Any(currentCellRoles & EMasterCellRoles::ChunkHost)) {
                        external = false;
                        externalCellTag = NotReplicatedCellTagSentinel;
                    } else {
                        THROW_ERROR_EXCEPTION("No secondary masters with a chunk host role were found");
                    }
                }
            }
        }

        if (externalCellTag == multicellManager->GetCellTag()) {
            external = false;
            externalCellTag = NotReplicatedCellTagSentinel;
        }

        if (isExternalizable && IsSequoiaId(hintId) && !external) {
            THROW_ERROR_EXCEPTION("Sequoia chunk owners cannot be non-external");
        }

        if (externalCellTag == multicellManager->GetPrimaryCellTag()) {
            THROW_ERROR_EXCEPTION("Cannot place externalizable nodes at primary cell");
        }

        if (externalCellTag != NotReplicatedCellTagSentinel) {
            if (!multicellManager->IsRegisteredMasterCell(externalCellTag)) {
                THROW_ERROR_EXCEPTION("Unknown cell tag %v", externalCellTag);
            }

            auto cellRoles = multicellManager->GetMasterCellRoles(externalCellTag);
            if (None(cellRoles & EMasterCellRoles::ChunkHost) && None(cellRoles & EMasterCellRoles::DedicatedChunkHost)) {
                THROW_ERROR_EXCEPTION("Cell with tag %v cannot host chunks", externalCellTag);
            }
        }

        // INodeTypeHandler::Create and ::FillAttributes may modify the attributes.
        IAttributeDictionaryPtr replicationExplicitAttributes;
        IAttributeDictionaryPtr replicationInheritedAttributes;
        if (external) {
            replicationExplicitAttributes = explicitAttributes->Clone();
            replicationInheritedAttributes = inheritedAttributes->Clone();
        }

        auto* trunkNode = cypressManager->CreateNode(
            handler,
            hintId,
            TCreateNodeContext{
                .ExternalCellTag = externalCellTag,
                .Transaction = Transaction_,
                .InheritedAttributes = inheritedAttributes,
                .ExplicitAttributes = explicitAttributes,
                .Account = account,
                .Shard = Shard_,
                .ServiceTrunkNode = ServiceTrunkNode_,
                .UnresolvedPathSuffix = UnresolvedPathSuffix_
            });

        if (Shard_) {
            cypressManager->SetShard(trunkNode, Shard_);
        }

        RegisterCreatedNode(trunkNode);

        handler->FillAttributes(trunkNode, inheritedAttributes, explicitAttributes);

        auto* node = cypressManager->LockNode(
            trunkNode,
            Transaction_,
            ELockMode::Exclusive,
            false,
            true);

        if (external) {
            if (IsTableType(trunkNode->GetType())) {
                auto* table = trunkNode->As<TTableNode>();
                auto schema = table->GetSchema();
                auto schemaId = schema->GetId();
                replicationExplicitAttributes->Remove("schema");
                replicationExplicitAttributes->Set("schema_id", schemaId);
                replicationExplicitAttributes->Set("schema_mode", table->GetSchemaMode());
            }

            const auto& transactionManager = Bootstrap_->GetTransactionManager();
            auto externalCellTag = node->GetExternalCellTag();
            auto externalizedTransactionId = transactionManager->ExternalizeTransaction(node->GetTransaction(), {externalCellTag});
            CreatedExternalNodes_.push_back(TCreatedExternalNode{
                .NodeType = trunkNode->GetType(),
                .NodeId = TVersionedNodeId(trunkNode->GetId(), externalizedTransactionId),
                .AccountId = account->GetId(),
                .ReplicationExplicitAttributes = std::move(replicationExplicitAttributes),
                .ReplicationInheritedAttributes = std::move(replicationInheritedAttributes),
                .ExternalCellTag = externalCellTag,
                .NativeContentRevision = trunkNode->GetContentRevision()
            });
        }

        if (type == EObjectType::PortalEntrance)  {
            CreatedPortalEntrances_.push_back(TCreatedPortalEntrance{
                .Node = StageNode(node->As<TPortalEntranceNode>()),
                .InheritedAttributes = inheritedAttributes->Clone(),
                .ExplicitAttributes = explicitAttributes->Clone()
            });
        } else if (type == EObjectType::Rootstock) {
            CreatedRootstocks_.push_back(TCreatedRootstock{
                .Node = StageNode(node->As<TRootstockNode>()),
                .InheritedAttributes = inheritedAttributes->Clone(),
                .ExplicitAttributes = explicitAttributes->Clone(),
            });
        }

        securityManager->UpdateMasterMemoryUsage(trunkNode);

        return cypressManager->GetNodeProxy(trunkNode, Transaction_);
    }

    TCypressNode* InstantiateNode(
        TNodeId id,
        TCellTag externalCellTag) override
    {
        const auto& cypressManager = Bootstrap_->GetCypressManager();
        auto* node = cypressManager->InstantiateNode(id, externalCellTag);

        if (Shard_) {
            cypressManager->SetShard(node, Shard_);
        }

        RegisterCreatedNode(node);

        return node;
    }

    TCypressNode* CloneNode(
        TCypressNode* sourceNode,
        ENodeCloneMode mode,
        IAttributeDictionary* inheritedAttributes,
        TNodeId hintId = NullObjectId) override
    {
        if (sourceNode->GetType() == EObjectType::Plugin) {
            // Nested plugins must be authorized against the destination namespace,
            // not against ACLs brought along with the copied subtree.
            auto* intendedParentNode = ServiceTrunkNode_;
            if (UnresolvedPathSuffix_.empty()) {
                intendedParentNode = intendedParentNode->GetParent();
            }
            Bootstrap_->GetSecurityManager()->ValidatePermission(
                intendedParentNode,
                EPermission::Administer);
        }

        // INodeTypeHandler::Clone and ::FillAttributes may modify the attributes.
        IAttributeDictionaryPtr replicationInheritedAttributes;
        // NB: Cloned node will be located on source node's cell, that means cloned node will be external iff source node is external.
        if (sourceNode->IsExternal()) {
            replicationInheritedAttributes = inheritedAttributes->Clone();
        }

        const auto& cypressManager = Bootstrap_->GetCypressManager();
        auto* clonedTrunkNode = cypressManager->CloneNode(sourceNode, this, mode, inheritedAttributes, hintId);

        const auto& handler = cypressManager->GetHandler(sourceNode);
        handler->FillAttributes(clonedTrunkNode, inheritedAttributes, nullptr);

        auto* clonedNode = cypressManager->LockNode(
            clonedTrunkNode,
            Transaction_,
            ELockMode::Exclusive,
            /*recursive*/ false,
            /*dontLockForeign*/ true);

        // NB: No need to call RegisterCreatedNode since
        // cloning a node involves calling ICypressNodeFactory::InstantiateNode,
        // which calls RegisterCreatedNode.

        if (clonedNode->IsExternal()) {
            const auto& transactionManager = Bootstrap_->GetTransactionManager();
            auto externalCellTag = clonedNode->GetExternalCellTag();
            auto externalizedSourceTransactionId = transactionManager->ExternalizeTransaction(sourceNode->GetTransaction(), {externalCellTag});
            auto externalizedClonedTransactionId = transactionManager->ExternalizeTransaction(clonedNode->GetTransaction(), {externalCellTag});

            ClonedExternalNodes_.push_back(TClonedExternalNode{
                .Mode = mode,
                .SourceNodeId = TVersionedObjectId(sourceNode->GetId(), externalizedSourceTransactionId),
                .ClonedNodeId = TVersionedObjectId(clonedNode->GetId(), externalizedClonedTransactionId),
                .CloneAccountId = clonedNode->Account()->GetId(),
                .ExternalCellTag = externalCellTag,
                .NativeContentRevision = clonedNode->GetContentRevision(),
                .ReplicationInheritedAttributes = std::move(replicationInheritedAttributes),
            });
        }

        NodeCloned_.Fire(sourceNode, clonedNode);

        return clonedNode;
    }

    TCypressNode* MaterializeNode(
        IAttributeDictionary* inheritedAttributes,
        TMaterializeNodeContext* context) override
    {
        // See SerializeNodeCore.
        using NYT::Load;
        auto sourceNodeId = Load<TNodeId>(*context);

        const auto& cypressManager = Bootstrap_->GetCypressManager();
        auto* clonedTrunkNode = cypressManager->MaterializeNode(context, this, sourceNodeId);

        const auto& handler = cypressManager->GetHandler(TypeFromId(sourceNodeId));
        handler->FillAttributes(clonedTrunkNode, inheritedAttributes, nullptr);

        auto* clonedNode = cypressManager->LockNode(
            clonedTrunkNode,
            Transaction_,
            ELockMode::Exclusive,
            false,
            true);

        // NB: No need to call RegisterCreatedNode since
        // cloning a node involves calling ICypressNodeFactory::InstantiateNode,
        // which calls RegisterCreatedNode.

        if (clonedNode->IsExternal()) {
            auto transactionId = Transaction_->GetId();

            // NB: Source node has been locked during LockCopySource, from source node's native cell.
            // Make sure to use correct transaction for copying.
            auto sourceNodeNativeCellTag = CellTagFromId(sourceNodeId);
            auto sourceNodeExternalizedTransactionId = transactionId;

            sourceNodeExternalizedTransactionId =
                NTransactionClient::MakeExternalizedTransactionId(transactionId, sourceNodeNativeCellTag);

            TMasterTableSchemaId schemaId;
            if (IsTableType(clonedTrunkNode->GetType())) {
                auto* table = clonedTrunkNode->As<TTableNode>();
                auto schema = table->GetSchema();
                schemaId = schema->GetId();
            }

            const auto& transactionManager = Bootstrap_->GetTransactionManager();
            auto externalCellTag = clonedNode->GetExternalCellTag();
            auto clonedNodeExternalizedTransactionId = transactionManager->ExternalizeTransaction(Transaction_, {externalCellTag});
            ClonedExternalNodes_.push_back(TClonedExternalNode{
                .Mode = context->GetMode(),
                .SourceNodeId = TVersionedObjectId(sourceNodeId, sourceNodeExternalizedTransactionId),
                .ClonedNodeId = TVersionedObjectId(clonedNode->GetId(), clonedNodeExternalizedTransactionId),
                .CloneAccountId = clonedNode->Account()->GetId(),
                .ExternalCellTag = externalCellTag,
                .SchemaIdHint = schemaId,
                .ReplicationInheritedAttributes = inheritedAttributes,
            });
        }

        return clonedNode;
    }

    void RegisterMovedIndex(TSecondaryIndex* source, TTableNode* clonedTrunkNode, bool isIndexTable) override
    {
        auto [it, inserted] = ClonedSecondaryIndices_.emplace(source, TClonedSecondaryIndexState{});

        if (isIndexTable) {
            it->second.ClonedIndexTable = clonedTrunkNode;
        } else {
            it->second.ClonedIndexedTable = clonedTrunkNode;
        }

        if (inserted) {
            it->second.SourceIndexedTable = Bootstrap_->GetTableManager()->GetTableNodeOrThrow(source->GetTableId());
            it->second.SourceIndexTable = Bootstrap_->GetTableManager()->GetTableNodeOrThrow(source->GetIndexTableId());
        }
    }

    void ValidateCloneIndices() override
    {
        if (ClonedSecondaryIndices_.empty()) {
            return;
        }

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        const auto& objectManager = Bootstrap_->GetObjectManager();
        const auto& tableManager = Bootstrap_->GetTableManager();

        auto* user = securityManager->GetAuthenticatedUser();
        if (auto* schema = objectManager->FindSchema(EObjectType::SecondaryIndex)) {
            securityManager->ValidatePermission(schema, user, EPermission::Create);
        }

        for (auto it : GetIteratorsSortedByKey(ClonedSecondaryIndices_)) {
            const auto& [sourceSecondaryIndex, state] = *it;
            YT_TLOG_ALERT_AND_THROW_UNLESS(
                state.SourceIndexedTable,
                "Source indexed table missing during index move validation")
                .With("SecondaryIndexId", sourceSecondaryIndex->GetId());

            YT_TLOG_ALERT_AND_THROW_UNLESS(
                state.SourceIndexTable,
                "Source index table missing during index move validation")
                .With("SecondaryIndexId", sourceSecondaryIndex->GetId());

            tableManager->ValidateSecondaryIndexCreationAndGetTables(
                sourceSecondaryIndex->GetKind(),
                state.ClonedIndexedTable ? state.ClonedIndexedTable->GetId() : state.SourceIndexedTable->GetId(),
                state.ClonedIndexTable ? state.ClonedIndexTable->GetId() : state.SourceIndexTable->GetId(),
                sourceSecondaryIndex->Predicate(),
                sourceSecondaryIndex->UnfoldedColumns(),
                sourceSecondaryIndex->EvaluatedColumnsSchema(),
                /*skipIsAlreadyIndexCheck*/ true);
        }
    }

    DEFINE_SIGNAL_OVERRIDE(void(TCypressNode*, TCypressNode*), NodeCloned);

private:
    NCellMaster::TBootstrap* const Bootstrap_;
    TCypressShard* const Shard_;
    TTransaction* const Transaction_;
    TAccount* const Account_;
    const TNodeFactoryOptions Options_;
    TCypressNode* const ServiceTrunkNode_;
    const TYPath UnresolvedPathSuffix_;

    std::vector<TCypressNode*> CreatedNodes_;
    std::vector<TObject*> StagedObjects_;

    struct TCreatedPortalEntrance
    {
        TPortalEntranceNode* Node;
        IAttributeDictionaryPtr InheritedAttributes;
        IAttributeDictionaryPtr ExplicitAttributes;
    };
    std::vector<TCreatedPortalEntrance> CreatedPortalEntrances_;

    struct TCreatedRootstock
    {
        TRootstockNode* Node;
        IAttributeDictionaryPtr InheritedAttributes;
        IAttributeDictionaryPtr ExplicitAttributes;
    };
    std::vector<TCreatedRootstock> CreatedRootstocks_;

    struct TClonedExternalNode
    {
        ENodeCloneMode Mode;
        TVersionedNodeId SourceNodeId;
        TVersionedNodeId ClonedNodeId;
        TAccountId CloneAccountId;
        TCellTag ExternalCellTag;
        NHydra::TRevision NativeContentRevision;
        TMasterTableSchemaId SchemaIdHint;
        IAttributeDictionaryPtr ReplicationInheritedAttributes;
    };
    std::vector<TClonedExternalNode> ClonedExternalNodes_;

    struct TCreatedExternalNode
    {
        EObjectType NodeType;
        TVersionedNodeId NodeId;
        TAccountId AccountId;
        IAttributeDictionaryPtr ReplicationExplicitAttributes;
        IAttributeDictionaryPtr ReplicationInheritedAttributes;
        TCellTag ExternalCellTag;
        NHydra::TRevision NativeContentRevision;
    };
    std::vector<TCreatedExternalNode> CreatedExternalNodes_;

    struct TClonedSecondaryIndexState
    {
        TTableNode* ClonedIndexedTable = nullptr;
        TTableNode* ClonedIndexTable = nullptr;
        TTableNode* SourceIndexedTable = nullptr;
        TTableNode* SourceIndexTable = nullptr;
    };
    THashMap<TSecondaryIndex*, TClonedSecondaryIndexState> ClonedSecondaryIndices_;

    struct TCreatedExternalObject
    {
        TObjectId ObjectId;
        EObjectType ObjectType;
        IAttributeDictionaryPtr Attributes;
        TCellTagSet ExternalCellTags;
    };
    std::vector<TCreatedExternalObject> CreatedExternalObjects_;

    void RegisterCreatedNode(TCypressNode* trunkNode)
    {
        YT_ASSERT(trunkNode->IsTrunk());
        StageNode(trunkNode);
        CreatedNodes_.push_back(trunkNode);
    }

    template <class T>
    T* StageNode(T* node)
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto* trunkNode = node->GetTrunkNode();
        objectManager->RefObject(trunkNode);
        StagedObjects_.push_back(trunkNode);
        return node;
    }

    void ReleaseStagedObjects()
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();
        for (auto* object : StagedObjects_) {
            objectManager->UnrefObject(object);
        }
        StagedObjects_.clear();
    }

    void ValidateCreateNonExternalNode(IAttributeDictionary* explicitAttributes) const
    {
        auto explicitExternal = explicitAttributes->Find<bool>("external");
        if (!explicitExternal || explicitExternal.value()) {
            return;
        }

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        const auto* user = securityManager->GetAuthenticatedUser();

        if (user->RecursiveMemberOf().contains(securityManager->GetSuperusersGroup())) {
            return;
        }

        static const std::string AllowExternalFalseKey("allow_external_false");
        auto attribute  = user->FindAttribute(AllowExternalFalseKey);
        if (attribute && ConvertTo<bool>(*attribute)) {
            return;
        }

        THROW_ERROR_EXCEPTION(
            "User %Qv is not allowed to create explicitly non-external nodes. "
            "Check for `external=%%false' in object attributes and do not specify "
            "this attribute",
            user->GetName());
    }

    const TDynamicCypressManagerConfigPtr& GetDynamicConfig()
    {
        const auto& configManager = Bootstrap_->GetConfigManager();
        return configManager->GetConfig()->CypressManager;
    }

    void CloneIndices() noexcept
    {
        if (ClonedSecondaryIndices_.empty()) {
            return;
        }

        const auto& tableManager = Bootstrap_->GetTableManager();
        const auto& objectManager = Bootstrap_->GetObjectManager();
        const auto& securityManager = Bootstrap_->GetSecurityManager();

        const auto& handler = objectManager->GetHandler(EObjectType::SecondaryIndex);
        auto* user = securityManager->GetAuthenticatedUser();

        for (auto it : GetIteratorsSortedByKey(ClonedSecondaryIndices_)) {
            const auto& [sourceSecondaryIndex, state] = *it;
            YT_VERIFY(state.SourceIndexedTable);
            YT_VERIFY(state.SourceIndexTable);

            auto* newTable = state.ClonedIndexedTable
                ? state.ClonedIndexedTable
                : state.SourceIndexedTable;
            auto* newIndexTable = state.ClonedIndexTable
                ? state.ClonedIndexTable
                : state.SourceIndexTable;

            // Cleanup old links to tables that did not move.
            if (!state.ClonedIndexTable) {
                state.SourceIndexTable->SetIndexTo(nullptr);
                sourceSecondaryIndex->SetIndexTableId(NullObjectId);
            }
            if (!state.ClonedIndexedTable) {
                state.SourceIndexedTable->MutableSecondaryIndices().erase(
                    sourceSecondaryIndex);
                sourceSecondaryIndex->SetTableId(NullObjectId);
            }

            auto* newSecondaryIndex = tableManager->CreateSecondaryIndex(
                /*hintId*/ NullObjectId,
                sourceSecondaryIndex->GetKind(),
                newTable,
                newIndexTable,
                newIndexTable->GetId(),
                sourceSecondaryIndex->Predicate(),
                sourceSecondaryIndex->UnfoldedColumns(),
                sourceSecondaryIndex->EvaluatedColumnsSchema());
            newSecondaryIndex->SetTableToIndexCorrespondence(
                sourceSecondaryIndex->GetTableToIndexCorrespondence());

            if (auto acd = handler->FindAcd(newSecondaryIndex)) {
                acd.AsMutable()->SetOwner(user);
            }

            auto replicatedAttributes = CreateEphemeralAttributes();
            replicatedAttributes->Set(
                EInternedAttributeKey::Kind.Unintern(),
                sourceSecondaryIndex->GetKind());
            replicatedAttributes->Set(
                EInternedAttributeKey::TableId.Unintern(),
                newTable->GetId());
            replicatedAttributes->Set(
                EInternedAttributeKey::IndexTableId.Unintern(),
                newIndexTable->GetId());
            replicatedAttributes->Set(
                EInternedAttributeKey::TableToIndexCorrespondence.Unintern(),
                sourceSecondaryIndex->GetTableToIndexCorrespondence());
            if (const auto& unfoldedColumns = sourceSecondaryIndex->UnfoldedColumns()) {
                replicatedAttributes->Set("unfolded_table_column", unfoldedColumns->TableColumn);
                replicatedAttributes->Set("unfolded_index_column", unfoldedColumns->IndexColumn);
            }
            if (const auto& evaluatedSchema = sourceSecondaryIndex->EvaluatedColumnsSchema()) {
                replicatedAttributes->Set(
                    EInternedAttributeKey::EvaluatedColumnsSchema.Unintern(),
                    evaluatedSchema);
            }

            if (const auto* userAttributes = sourceSecondaryIndex->GetAttributes()) {
                auto* mutableAttributes = newSecondaryIndex->GetMutableAttributes();
                for (const auto& [key, value] : userAttributes->Attributes()) {
                    mutableAttributes->Set(key, value);
                    replicatedAttributes->Set(key, value);
                }
            }

            objectManager->UnrefObject(sourceSecondaryIndex);

            CreatedExternalObjects_.push_back(TCreatedExternalObject{
                .ObjectId = newSecondaryIndex->GetId(),
                .ObjectType = EObjectType::SecondaryIndex,
                .Attributes = std::move(replicatedAttributes),
                .ExternalCellTags = handler->GetReplicationCellTags(newSecondaryIndex),
            });
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TNodeTypeHandler
    : public TObjectTypeHandlerBase<TCypressNode>
{
public:
    TNodeTypeHandler(
        TCypressManager* owner,
        INodeTypeHandlerPtr underlyingHandler);

    ETypeFlags GetFlags() const override
    {
        return UnderlyingHandler_->GetFlags();
    }

    EObjectType GetType() const override
    {
        return UnderlyingHandler_->GetObjectType();
    }

    TObject* FindObject(TObjectId id) override
    {
        const auto& cypressManager = Bootstrap_->GetCypressManager();
        return cypressManager->FindNode(TVersionedNodeId(id));
    }

    std::unique_ptr<TObject> InstantiateObject(TObjectId /*id*/) override
    {
        YT_ABORT();
    }

    TObject* CreateObject(
        TObjectId /*hintId*/,
        IAttributeDictionary* /*attributes*/) override
    {
        THROW_ERROR_EXCEPTION("Cypress nodes cannot be created via this call");
    }

private:
    TCypressManager* const Owner_;
    const INodeTypeHandlerPtr UnderlyingHandler_;

    TCellTagSet DoGetReplicationCellTags(const TCypressNode* node) override
    {
        auto externalCellTag = node->GetExternalCellTag();
        return externalCellTag == NotReplicatedCellTagSentinel ? EmptyCellTags() : TCellTagSet{externalCellTag};
    }

    std::string DoGetName(const TCypressNode* node) override;
    NYPath::TYPath DoGetPath(const TCypressNode* node) override;

    IObjectProxyPtr DoGetProxy(
        TCypressNode* node,
        TTransaction* transaction) override
    {
        const auto& cypressManager = Bootstrap_->GetCypressManager();
        return cypressManager->GetNodeProxy(node, transaction);
    }

    TAccessControlDescriptor* DoFindAcd(TCypressNode* node) override
    {
        return &node->GetTrunkNode()->Acd();
    }

    TAcdList DoListAcds(TCypressNode* node) override
    {
        return UnderlyingHandler_->ListAcds(node->GetTrunkNode());
    }

    std::optional<std::vector<std::string>> DoListColumns(TCypressNode* node) override
    {
        return UnderlyingHandler_->ListColumns(node);
    }

    TObject* DoGetParent(TCypressNode* node) override
    {
        return node->GetParent();
    }

    void DoDestroySequoiaObject(
        TCypressNode* node,
        const ISequoiaTransactionPtr& transaction) noexcept override
    {
        return UnderlyingHandler_->DestroySequoiaObject(
            node,
            transaction);
    }

    void CheckInvariants(TBootstrap* bootstrap) override
    {
        for (auto [nodeId, node] : bootstrap->GetCypressManager()->Nodes()) {
            if (node->GetType() == GetType()) {
                node->CheckInvariants(bootstrap);
            }
        }
    }

    void DoZombifyObject(TCypressNode* node) noexcept override;
    void DoDestroyObject(TCypressNode* node) noexcept override;
    void DoRecreateObjectAsGhost(TCypressNode* node) noexcept override;
};

////////////////////////////////////////////////////////////////////////////////

class TLockTypeHandler
    : public TObjectTypeHandlerWithMapBase<TLock>
{
public:
    explicit TLockTypeHandler(TCypressManager* owner);

    EObjectType GetType() const override
    {
        return EObjectType::Lock;
    }

private:
    IObjectProxyPtr DoGetProxy(
        TLock* lock,
        TTransaction* /*transaction*/) override
    {
        return CreateLockProxy(Bootstrap_, &Metadata_, lock);
    }
};

////////////////////////////////////////////////////////////////////////////////

class TResourceUsageVisitor
    : public ICypressNodeVisitor
{
public:
    TResourceUsageVisitor(
        TBootstrap* bootstrap,
        TCypressNode* trunkRootNode,
        TTransaction* rootNodeTransaction)
        : Bootstrap_(bootstrap)
        , TrunkRootNode_(trunkRootNode)
        , RootNodeTransaction_(rootNodeTransaction)
    { }

    TFuture<TYsonString> Run()
    {
        const auto& hydraFacade = Bootstrap_->GetHydraFacade();
        auto invoker = hydraFacade->IsAutomatonLocked()
            ? hydraFacade->CreateEpochInvoker(GetCurrentInvoker())
            : hydraFacade->GetEpochAutomatonInvoker(EAutomatonThreadQueue::CypressTraverser);
        TraverseCypress(
            Bootstrap_->GetCypressManager(),
            Bootstrap_->GetTransactionManager(),
            Bootstrap_->GetObjectManager(),
            Bootstrap_->GetSecurityManager(),
            std::move(invoker),
            TrunkRootNode_,
            RootNodeTransaction_,
            this);
        return Promise_.ToFuture();
    }

private:
    TBootstrap* const Bootstrap_;
    TCypressNode* const TrunkRootNode_;
    TTransaction* const RootNodeTransaction_;

    const TPromise<TYsonString> Promise_ = NewPromise<TYsonString>();
    TRichClusterResources LocalCellResourceUsage_;
    std::vector<TFuture<TRichClusterResources>> RemoteCellResourceUsage_;

    void OnNode(TCypressNode* trunkNode, TTransaction* transaction) override
    {
        const auto& cypressManager = Bootstrap_->GetCypressManager();
        auto* node = cypressManager->GetVersionedNode(trunkNode, transaction);
        if (node->GetType() == EObjectType::PortalEntrance) {
            const auto& objectManager = Bootstrap_->GetObjectManager();
            const auto& handler = objectManager->GetHandler(node);
            auto proxy = handler->GetProxy(node, transaction);

            auto asyncResourceUsage = proxy->GetBuiltinAttributeAsync(EInternedAttributeKey::RecursiveResourceUsage)
                .Apply(BIND([=, this, this_ = MakeStrong(this)] (const TYsonString& ysonResourceUsage) {
                    TRichClusterResources result;
                    DeserializeRichClusterResources(result, ConvertToNode(ysonResourceUsage), Bootstrap_);
                    return result;
                }).AsyncVia(GetCurrentInvoker()));

            RemoteCellResourceUsage_.push_back(std::move(asyncResourceUsage));
        } else {
            LocalCellResourceUsage_ += GetNodeResourceUsage(node);
        }
    }

    void OnError(const TError& error) override
    {
        auto wrappedError = TError("Error computing recursive resource usage")
            .With(error);
        Promise_.Set(wrappedError);
    }

    void OnCompleted() override
    {
        AllSucceeded(std::move(RemoteCellResourceUsage_))
            .Subscribe(BIND([=, this, this_ = MakeStrong(this)] (const TErrorOr<std::vector<TRichClusterResources>>& resourceUsageOrError) {
                if (!resourceUsageOrError.IsOK()) {
                    OnError(resourceUsageOrError);
                    return;
                }

                const auto& resourceUsage = resourceUsageOrError.Value();
                auto result = std::accumulate(resourceUsage.begin(), resourceUsage.end(), LocalCellResourceUsage_);

                TStringStream output;
                TBufferedYsonWriter writer(&output, EYsonFormat::Binary);
                SerializeRichClusterResources(result, &writer, Bootstrap_);
                writer.Flush();
                Promise_.Set(TYsonString(output.Str()));
            }).Via(GetCurrentInvoker()));
    }
};

////////////////////////////////////////////////////////////////////////////////

class TCypressManager
    : public ICypressManager
    , public TMasterAutomatonPart
{
public:
    explicit TCypressManager(TBootstrap* bootstrap)
        : TMasterAutomatonPart(bootstrap, EAutomatonThreadQueue::CypressManager)
        , AccessTracker_(New<TAccessTracker>(bootstrap))
        , NodeMap_(TNodeMapTraits(this))
        , TypeToHandler_(std::make_unique<TEnumIndexedArray<NObjectClient::EObjectType, INodeTypeHandlerPtr>>())
        , RecursiveResourceUsageCache_(New<TRecursiveResourceUsageCache>(
            std::nullopt,
            Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(NCellMaster::EAutomatonThreadQueue::RecursiveResourceUsageCache)))
    {
        YT_ASSERT_INVOKER_THREAD_AFFINITY(Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(NCellMaster::EAutomatonThreadQueue::Default), AutomatonThread);

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        RootNodeId_ = MakeWellKnownId(EObjectType::MapNode, multicellManager->GetCellTag());
        RootShardId_ = MakeCypressShardId(RootNodeId_);
        ResolveCache_ = New<TResolveCache>(RootNodeId_, multicellManager->IsPrimaryMaster());

        RegisterHandler(New<TStringNodeTypeHandler>(Bootstrap_));
        RegisterHandler(New<TInt64NodeTypeHandler>(Bootstrap_));
        RegisterHandler(New<TUint64NodeTypeHandler>(Bootstrap_));
        RegisterHandler(New<TDoubleNodeTypeHandler>(Bootstrap_));
        RegisterHandler(New<TBooleanNodeTypeHandler>(Bootstrap_));
        RegisterHandler(New<TCypressMapNodeTypeHandler>(Bootstrap_));
        RegisterHandler(CreateLinkNodeTypeHandler(Bootstrap_, ELinkType::Cypress));
        RegisterHandler(CreateLinkNodeTypeHandler(Bootstrap_, ELinkType::Sequoia));
        RegisterHandler(CreateDocumentNodeTypeHandler(Bootstrap_));
        RegisterHandler(CreateShardMapTypeHandler(Bootstrap_));
        RegisterHandler(CreatePortalEntranceTypeHandler(Bootstrap_));
        RegisterHandler(CreatePortalExitTypeHandler(Bootstrap_));
        RegisterHandler(CreatePortalEntranceMapTypeHandler(Bootstrap_));
        RegisterHandler(CreatePortalExitMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateRootstockTypeHandler(Bootstrap_));
        RegisterHandler(CreateScionTypeHandler(Bootstrap_));
        RegisterHandler(CreateRootstockMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateScionMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateClusterProxyNodeTypeHandler(Bootstrap_));
        RegisterHandler(New<TSequoiaMapNodeTypeHandler>(Bootstrap_));

        RegisterHandler(CreateSysNodeTypeHandler(Bootstrap_));
        RegisterHandler(CreateChunkLocationMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateChunksSampleMapTypeHandler(Bootstrap_, EObjectType::LostVitalChunksSampleMap));
        RegisterHandler(CreateChunksSampleMapTypeHandler(Bootstrap_, EObjectType::DataMissingChunksSampleMap));
        RegisterHandler(CreateChunksSampleMapTypeHandler(Bootstrap_, EObjectType::ParityMissingChunksSampleMap));
        RegisterHandler(CreateChunksSampleMapTypeHandler(Bootstrap_, EObjectType::OldestPartMissingChunksSampleMap));
        RegisterHandler(CreateChunksSampleMapTypeHandler(Bootstrap_, EObjectType::QuorumMissingChunksSampleMap));
        RegisterHandler(CreateChunksSampleMapTypeHandler(Bootstrap_, EObjectType::InconsistentlyPlacedChunksSampleMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::ChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::LostChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::LostVitalChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::PrecariousChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::PrecariousVitalChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::UnderreplicatedChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::OverreplicatedChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::DataMissingChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::ParityMissingChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::OldestPartMissingChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::QuorumMissingChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::UnsafelyPlacedChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::InconsistentlyPlacedChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::UnexpectedOverreplicatedChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::ReplicaTemporarilyUnavailableChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::ForeignChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::LocalLostChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::LocalLostVitalChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::LocalPrecariousChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::LocalPrecariousVitalChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::LocalUnderreplicatedChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::LocalOverreplicatedChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::LocalDataMissingChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::LocalParityMissingChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::LocalOldestPartMissingChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::LocalQuorumMissingChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::LocalUnsafelyPlacedChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::LocalInconsistentlyPlacedChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::LocalUnexpectedOverreplicatedChunkMap));
        RegisterHandler(CreateChunkMapTypeHandler(Bootstrap_, EObjectType::LocalReplicaTemporarilyUnavailableChunkMap));
        RegisterHandler(CreateChunkViewMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateChunkListMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateMediumMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateForeignTransactionMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateTopmostTransactionMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateTransactionMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateLockMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateOrchidTypeHandler(Bootstrap_));
        RegisterHandler(CreatePluginNodeTypeHandler(Bootstrap_));
        RegisterHandler(CreateClusterNodeNodeTypeHandler(Bootstrap_));
        RegisterHandler(CreateHostMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateRackMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateClusterNodeMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateFlavoredNodeMapTypeHandler(Bootstrap_, EObjectType::DataNodeMap));
        RegisterHandler(CreateFlavoredNodeMapTypeHandler(Bootstrap_, EObjectType::ExecNodeMap));
        RegisterHandler(CreateFlavoredNodeMapTypeHandler(Bootstrap_, EObjectType::TabletNodeMap));
        RegisterHandler(CreateFlavoredNodeMapTypeHandler(Bootstrap_, EObjectType::ChaosNodeMap));
        RegisterHandler(CreateDataCenterMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateFileTypeHandler(Bootstrap_));
        RegisterHandler(CreateMasterTableSchemaMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateTableTypeHandler(Bootstrap_));
        RegisterHandler(CreateReplicatedTableTypeHandler(Bootstrap_));
        RegisterHandler(CreateReplicationLogTableTypeHandler(Bootstrap_));
        RegisterHandler(CreateJournalTypeHandler(Bootstrap_));
        RegisterHandler(CreateAccountMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateAccountResourceUsageLeaseMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateUserMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateGroupMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateNetworkProjectMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateProxyRoleMapTypeHandler(Bootstrap_, NApi::EProxyKind::Http));
        RegisterHandler(CreateProxyRoleMapTypeHandler(Bootstrap_, NApi::EProxyKind::Rpc));
        RegisterHandler(CreatePoolTreeMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateCellNodeTypeHandler(Bootstrap_));
        RegisterHandler(CreateCellBundleMapTypeHandler(Bootstrap_, ECellarType::Chaos));
        RegisterHandler(CreateCellMapTypeHandler(Bootstrap_, ECellarType::Chaos));
        RegisterHandler(CreateVirtualCellMapTypeHandler(Bootstrap_, ECellarType::Chaos));
        RegisterHandler(CreateCellBundleMapTypeHandler(Bootstrap_, ECellarType::Tablet));
        RegisterHandler(CreateCellMapTypeHandler(Bootstrap_, ECellarType::Tablet));
        RegisterHandler(CreateVirtualCellMapTypeHandler(Bootstrap_, ECellarType::Tablet));
        RegisterHandler(CreateTabletMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateTabletActionMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateAreaMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateMasterCellGroupMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateHunkStorageTypeHandler(Bootstrap_));
        RegisterHandler(CreateCellOrchidTypeHandler(Bootstrap_));
        RegisterHandler(CreateEstimatedCreationTimeMapTypeHandler(Bootstrap_));
        RegisterHandler(CreateAccessControlObjectNamespaceMapTypeHandler(Bootstrap_));
        // COMPAT(babenko): drop
        RegisterHandler(CreateVirtualTypeHandler(
            bootstrap,
            EObjectType::ZookeeperShardMap,
            BIND_NO_PROPAGATE([=] (INodePtr /*owningNode*/) -> IYPathServicePtr {
                static const auto result = GetEphemeralNodeFactory()->CreateMap();
                return result;
            }),
            EVirtualNodeOptions::RedirectSelf));

        RegisterLoader(
            "CypressManager.Keys",
            BIND_NO_PROPAGATE(&TCypressManager::LoadKeys, Unretained(this)));
        RegisterLoader(
            "CypressManager.Values",
            BIND_NO_PROPAGATE(&TCypressManager::LoadValues, Unretained(this)));

        RegisterSaver(
            ESyncSerializationPriority::Keys,
            "CypressManager.Keys",
            BIND_NO_PROPAGATE(&TCypressManager::SaveKeys, Unretained(this)));
        RegisterSaver(
            ESyncSerializationPriority::Values,
            "CypressManager.Values",
            BIND_NO_PROPAGATE(&TCypressManager::SaveValues, Unretained(this)));

        RegisterMethod(BIND_NO_PROPAGATE(&TCypressManager::HydraUpdateAccessStatistics, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TCypressManager::HydraTouchNodes, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TCypressManager::HydraEnqueueSymlinksToSequoia, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TCypressManager::HydraCreateForeignNode, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TCypressManager::HydraCloneForeignNode, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TCypressManager::HydraLockForeignNode, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TCypressManager::HydraUnlockForeignNode, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TCypressManager::HydraDestroyForeignNodeBeingCreated, Unretained(this)));

        RegisterMethod(BIND_NO_PROPAGATE(&TCypressManager::HydraSetTableSchemas, Unretained(this)));
    }

    void Initialize() override
    {
        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        transactionManager->SubscribeTransactionCommitted(BIND_NO_PROPAGATE(
            &TCypressManager::OnTransactionCommitted,
            MakeStrong(this)));
        transactionManager->SubscribeTransactionAborted(BIND_NO_PROPAGATE(
            &TCypressManager::OnTransactionAborted,
            MakeStrong(this)));

        transactionManager->RegisterTransactionActionHandlers<NApi::NNative::NProto::TReqMergeToTrunkAndUnlockNode>({
            .Commit = BIND_NO_PROPAGATE(&TCypressManager::HydraCommitMergeToTrunkAndUnlockNode, Unretained(this)),
        });

        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->RegisterHandler(New<TLockTypeHandler>(this));
        objectManager->RegisterHandler(CreateShardTypeHandler(Bootstrap_, &ShardMap_));
        objectManager->RegisterHandler(CreateAccessControlObjectTypeHandler(Bootstrap_, &AccessControlObjectMap_));
        objectManager->RegisterHandler(CreateAccessControlObjectNamespaceTypeHandler(Bootstrap_, &AccessControlObjectNamespaceMap_));

        const auto& configManager = Bootstrap_->GetConfigManager();
        configManager->SubscribeConfigChanged(BIND_NO_PROPAGATE(&TCypressManager::OnDynamicConfigChanged, MakeWeak(this)));

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (multicellManager->IsPrimaryMaster()) {
            multicellManager->SubscribeReplicateKeysToSecondaryMaster(
                BIND_NO_PROPAGATE(&TCypressManager::OnReplicateKeysToSecondaryMaster, MakeWeak(this)));
            multicellManager->SubscribeReplicateValuesToSecondaryMaster(
                BIND_NO_PROPAGATE(&TCypressManager::OnReplicateValuesToSecondaryMaster, MakeWeak(this)));
        }
    }

    void OnReplicateKeysToSecondaryMaster(TCellTag cellTag)
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();

        auto accessControlObjectNamespaces = GetValuesSortedByKey(AccessControlObjectNamespaceMap_);
        for (auto* accessControlObjectNamespace : accessControlObjectNamespaces) {
            objectManager->ReplicateObjectCreationToSecondaryMaster(accessControlObjectNamespace, cellTag);
        }

        auto accessControlObjects = GetValuesSortedByKey(AccessControlObjectMap_);
        for (auto* accessControlObject : accessControlObjects) {
            objectManager->ReplicateObjectCreationToSecondaryMaster(accessControlObject, cellTag);
        }
    }

    void OnReplicateValuesToSecondaryMaster(TCellTag cellTag)
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();

        auto accessControlObjectNamespaces = GetValuesSortedByKey(AccessControlObjectNamespaceMap_);
        for (auto* accessControlObjectNamespace : accessControlObjectNamespaces) {
            objectManager->ReplicateObjectAttributesToSecondaryMaster(accessControlObjectNamespace, cellTag);
        }

        auto accessControlObjects = GetValuesSortedByKey(AccessControlObjectMap_);
        for (auto* accessControlObject : accessControlObjects) {
            objectManager->ReplicateObjectAttributesToSecondaryMaster(accessControlObject, cellTag);
        }
    }

    void RegisterHandler(INodeTypeHandlerPtr handler) override
    {
        // No thread affinity is given here.
        // This will be called during init-time only.
        YT_VERIFY(handler);

        auto type = handler->GetObjectType();
        YT_VERIFY(IsVersionedType(type));
        YT_VERIFY(!(*TypeToHandler_)[type]);
        (*TypeToHandler_)[type] = handler;

        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->RegisterHandler(New<TNodeTypeHandler>(this, handler));
    }

    const INodeTypeHandlerPtr& FindHandler(EObjectType type) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        if (type < TEnumTraits<EObjectType>::GetMinValue() || type > TEnumTraits<EObjectType>::GetMaxValue()) {
            return NullTypeHandler;
        }

        return (*TypeToHandler_)[type];
    }

    const INodeTypeHandlerPtr& GetHandler(EObjectType type) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        const auto& handler = FindHandler(type);
        YT_VERIFY(handler);
        return handler;
    }

    const INodeTypeHandlerPtr& GetHandler(const TCypressNode* node) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return GetHandler(node->GetType());
    }


    TCypressShard* CreateShard(TCypressShardId shardId) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto shardHolder = TPoolAllocator::New<TCypressShard>(shardId);
        auto* shard = shardHolder.get();
        ShardMap_.Insert(shardId, std::move(shardHolder));
        return shard;
    }

    void SetShard(TCypressNode* node, TCypressShard* shard) override
    {
        YT_ASSERT(node->IsTrunk());
        YT_ASSERT(!node->GetShard());

        node->SetShard(shard);

        if (auto* account = node->Account().Get()) {
            UpdateShardNodeCount(shard, account, +1);
        }

        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->RefObject(shard);
    }

    void ResetShard(TCypressNode* node) override
    {
        YT_ASSERT(node->IsTrunk());

        auto shard = node->GetShard();
        if (!shard) {
            return;
        }

        node->SetShard(nullptr);

        if (auto* account = node->Account().Get()) {
            UpdateShardNodeCount(shard, account, -1);
        }

        if (shard->GetRoot() == node) {
            shard->SetRoot(nullptr);
        }

        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->UnrefObject(shard);
    }

    void UpdateShardNodeCount(
        TCypressShard* shard,
        TAccount* account,
        int delta) override
    {
        auto it = shard->AccountStatistics().find(account);
        if (it == shard->AccountStatistics().end()) {
            it = shard->AccountStatistics().emplace(account, TCypressShardAccountStatistics()).first;
        }
        auto& statistics = it->second;
        statistics.NodeCount += delta;
        if (statistics.IsZero()) {
            shard->AccountStatistics().erase(it);
        }
    }

    std::unique_ptr<ICypressNodeFactory> CreateNodeFactory(
        TCypressShard* shard,
        TTransaction* transaction,
        TAccount* account,
        const TNodeFactoryOptions& options,
        TCypressNode* serviceTrunkNode,
        TYPath unresolvedPathSuffix) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        return std::make_unique<TNodeFactory>(
            Bootstrap_,
            shard,
            transaction,
            account,
            options,
            serviceTrunkNode,
            std::move(unresolvedPathSuffix));
    }

    TCypressNode* CreateNode(
        const INodeTypeHandlerPtr& handler,
        TNodeId hintId,
        const TCreateNodeContext& context) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(handler);
        YT_VERIFY(context.Account);
        YT_VERIFY(context.InheritedAttributes);
        YT_VERIFY(context.ExplicitAttributes);

        ValidateCreatedNodeTypePermission(handler->GetObjectType());

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        auto* user = securityManager->GetAuthenticatedUser();
        securityManager->ValidatePermission(context.Account, user, NSecurityServer::EPermission::Use);

        auto nodeHolder = handler->Create(hintId, context);
        auto* node = RegisterNode(std::move(nodeHolder));

        // Set owner.
        {
            auto acd = securityManager->GetAcd(node).AsMutable();
            acd->SetOwner(user);
        }

        NodeCreated_.Fire(node);

        return node;
    }

    TCypressNode* InstantiateNode(
        TNodeId id,
        TCellTag externalCellTag) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto type = TypeFromId(id);
        const auto& handler = GetHandler(type);
        auto nodeHolder = handler->Instantiate(
            TVersionedNodeId(id),
            externalCellTag);
        return RegisterNode(std::move(nodeHolder));
    }

    TCypressNode* CloneNode(
        TCypressNode* sourceNode,
        ICypressNodeFactory* factory,
        ENodeCloneMode mode,
        IAttributeDictionary* inheritedAttributes,
        TNodeId hintId = NullObjectId) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(sourceNode);
        YT_VERIFY(factory);
        YT_VERIFY(inheritedAttributes);

        ValidateCreatedNodeTypePermission(sourceNode->GetType());

        auto* clonedAccount = factory->GetClonedNodeAccount(sourceNode->Account().Get());
        factory->ValidateClonedAccount(
            mode,
            sourceNode->Account().Get(),
            sourceNode->GetTotalResourceUsage(),
            clonedAccount);

        return DoCloneNode(
            sourceNode,
            factory,
            hintId,
            mode,
            inheritedAttributes);
    }

    TCypressNode* MaterializeNode(
        TMaterializeNodeContext* context,
        ICypressNodeFactory* factory,
        TNodeId sourceNodeId) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(context);
        YT_VERIFY(factory);

        // See SerializeNodeCore.
        auto type = Load<EObjectType>(*context);
        if (context->GetMaterializeAsSequoiaNode()) {
            type = MaybeConvertToSequoiaType(type);
        } else if (!context->GetMaterializeAsSequoiaNode()) {
            type = MaybeConvertToCypressType(type);
        }

        ValidateCreatedNodeTypePermission(type);

        auto externalCellTag = Load<TCellTag>(*context);
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (externalCellTag == multicellManager->GetCellTag()) {
            THROW_ERROR_EXCEPTION("Cannot copy node %v to cell %v since the latter is its external cell",
                sourceNodeId,
                externalCellTag);
        }
        context->SetExternalCellTag(externalCellTag);

        const auto& handler = GetHandler(type);
        auto clonedNode = handler->MaterializeNode(context, factory);

        NodeCreated_.Fire(clonedNode);

        return clonedNode;
    }

    TCypressMapNode* GetRootNode() const override
    {
        VerifyPersistentStateRead();

        return RootNode_;
    }

    TCypressShard* GetRootCypressShard() const override
    {
        VerifyPersistentStateRead();

        return RootShard_;
    }

    bool IsShardRoot(const TObject* object) const override
    {
        return object == GetRootNode() ||
            object->GetType() == EObjectType::PortalExit;
    }

    TCypressNode* GetNodeOrThrow(TVersionedNodeId id) override
    {
        VerifyPersistentStateRead();

        auto* node = FindNode(id);
        // NB: Branches always have zero ref counter.
        if (!node || (!id.TransactionId && !IsObjectAlive(node))) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::ResolveError,
                "No such node %v",
                id);
        }

        return node;
    }

    TYPath GetNodePath(
        TCypressNode* trunkNode,
        TTransaction* transaction,
        EPathRootType* pathRootType = nullptr) override
    {
        auto fallbackToId = [&] {
            if (pathRootType) {
                *pathRootType = EPathRootType::Other;
            }
            return FromObjectId(trunkNode->GetId());
        };

        using TToken = std::variant<TStringBuf, int>;
        TCompactVector<TToken, 64> tokens;

        auto* currentNode = GetVersionedNode(trunkNode, transaction);
        while (true) {
            auto* currentTrunkNode = currentNode->GetTrunkNode();
            auto* currentParentTrunkNode = currentNode->GetParent();
            if (!currentParentTrunkNode) {
                break;
            }
            auto* currentParentNode = GetVersionedNode(currentParentTrunkNode, transaction);

            YT_VERIFY(currentParentTrunkNode->GetNodeType() == ENodeType::Map);

            auto key = FindMapNodeChildKey(currentParentNode->As<TCypressMapNode>(), currentTrunkNode);
            if (!key.data()) {
                return fallbackToId();
            }

            tokens.emplace_back(key);
            currentNode = currentParentNode;
        }

        TStringBuilder builder;

        if (currentNode->GetTrunkNode() == RootNode_) {
            builder.AppendChar('/');
            if (pathRootType) {
                *pathRootType = EPathRootType::RootNode;
            }
        } else if (currentNode->GetType() == EObjectType::PortalExit) {
            const auto* portalExit = currentNode->GetTrunkNode()->As<TPortalExitNode>();
            builder.AppendString(portalExit->GetPath());
            if (pathRootType) {
                *pathRootType = EPathRootType::PortalExit;
            }
        } else if (
            currentNode->ImmutableSequoiaProperties() &&
            currentNode->IsNative() &&
            currentNode->GetReachable())
        {
            builder.AppendString(currentNode->ImmutableSequoiaProperties()->Path);
            if (pathRootType) {
                *pathRootType = EPathRootType::SequoiaNode;
            }
        } else {
            return fallbackToId();
        }

        for (auto it = tokens.rbegin(); it != tokens.rend(); ++it) {
            auto token = *it;
            builder.AppendChar('/');
            Visit(token,
                [&] (TStringBuf value) {
                    AppendYPathLiteral(&builder, value);
                },
                [&] (int value) {
                    AppendYPathLiteral(&builder, value);
                });
        }

        return builder.Flush();
    }

    TYPath GetNodePath(const ICypressNodeProxy* nodeProxy, EPathRootType* pathRootType = nullptr) override
    {
        return GetNodePath(nodeProxy->GetTrunkNode(), nodeProxy->GetTransaction(), pathRootType);
    }

    TCypressNode* ResolvePathToTrunkNode(
        const TYPath& path,
        const std::optional<std::string>& service,
        const std::optional<std::string>& method,
        TTransaction* transaction) override
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto* object = objectManager->ResolvePathToLocalObject(
            path,
            service,
            method,
            transaction,
            IObjectManager::TResolvePathOptions{});
        return CastObjectToCypressNodeOrThrow(object, path);
    }

    TCypressNode* CastObjectToCypressNodeOrThrow(TObject* object, const TYPath& path)
    {
        if (!IsVersionedType(object->GetType())) {
            THROW_ERROR_EXCEPTION("Path %v points to a nonversioned %Qlv object instead of a node",
                path,
                object->GetType());
        }
        return object->As<TCypressNode>();
    }

    ICypressNodeProxyPtr ResolvePathToNodeProxy(
        const TYPath& path,
        const std::optional<std::string>& service,
        const std::optional<std::string>& method,
        TTransaction* transaction) override
    {
        auto* trunkNode = ResolvePathToTrunkNode(path, service, method, transaction);
        return GetNodeProxy(trunkNode, transaction);
    }

    ICypressNodeProxyPtr TryResolvePathToNodeProxy(
        const TYPath& path,
        const std::optional<std::string>& service,
        const std::optional<std::string>& method,
        TTransaction* transaction) override
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto* object = objectManager->ResolvePathToObject(
            path,
            service,
            method,
            transaction,
            IObjectManager::TResolvePathOptions{});
        return object
            ? GetNodeProxy(CastObjectToCypressNodeOrThrow(object, path), transaction)
            : nullptr;
    }

    TCypressNode* FindNode(
        TCypressNode* trunkNode,
        TTransaction* transaction) override
    {
        VerifyPersistentStateRead();

        YT_ASSERT(trunkNode->IsTrunk());

        // Fast path -- no transaction.
        if (!transaction) {
            return trunkNode;
        }

        TVersionedNodeId versionedId(trunkNode->GetId(), GetObjectId(transaction));
        return FindNode(versionedId);
    }

    TCypressNode* GetVersionedNode(
        TCypressNode* trunkNode,
        TTransaction* transaction) override
    {
        VerifyPersistentStateRead();

        YT_ASSERT(trunkNode->IsTrunk());

        auto* currentTransaction = transaction;
        while (true) {
            auto* currentNode = FindNode(trunkNode, currentTransaction);
            if (currentNode) {
                return currentNode;
            }
            currentTransaction = currentTransaction->GetParent();
        }
    }

    ICypressNodeProxyPtr GetNodeProxy(
        TCypressNode* trunkNode,
        TTransaction* transaction) override
    {
        VerifyPersistentStateRead();

        YT_ASSERT(trunkNode->IsTrunk());

        const auto& handler = GetHandler(trunkNode);
        return handler->GetProxy(trunkNode, transaction);
    }

    bool CanLock(TCypressNode* trunkNode, const TLockRequest& request, bool recursive) override
    {
        auto checkResult = CheckLock(
            trunkNode,
            /*transaction*/ nullptr,
            request,
            recursive);
        return std::holds_alternative<TCheckLockSuccess>(checkResult);
    }

    TError AcquirePrelock(
        TTransaction* owningTransaction,
        TTransaction* lockingTransaction,
        TCypressNode* trunkNode,
        const TLockRequest& request) override
    {
        auto checkResult = CheckLock(
            trunkNode,
            lockingTransaction,
            request,
            /*recursive*/ false);

        return Visit(std::move(checkResult),
            [&] (TCheckLockSuccess) {
                const auto& prelockTracker = Bootstrap_->GetPrelockTracker();
                prelockTracker->AcquirePrelockUnchecked(owningTransaction, lockingTransaction, trunkNode->GetId(), request);
                return TError();
            },
            [&] (auto error) {
                return std::move(error).Error;
            });
    }

    TCypressNode* LockNode(
        TCypressNode* trunkNode,
        TTransaction* transaction,
        const TLockRequest& request,
        bool recursive = false,
        bool dontLockForeign = false) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_ASSERT(trunkNode->IsTrunk());
        YT_VERIFY(request.Mode != ELockMode::None);
        YT_VERIFY(!recursive || request.Key.Kind == ELockKeyKind::None);
        YT_VERIFY(!transaction || IsObjectAlive(transaction));

        auto checkResult = CheckLock(trunkNode, transaction, request, recursive);

        Visit(std::move(checkResult),
            [&] (TCheckLockSuccess) { },
            [&] (auto error) {
                THROW_ERROR std::move(error).Error;
            });

        if ((!transaction || !recursive) && IsLockRedundant(trunkNode, transaction, request)) {
            return GetVersionedNode(trunkNode, transaction);
        }

        TCypressNode* lockedNode = nullptr;
        ForEachSubtreeNode(trunkNode, transaction, recursive, [&] (TCypressNode* child) {
            auto* lock = DoCreateLock(child, transaction, request, true);
            auto* lockedChild = DoAcquireLock(lock, dontLockForeign);
            if (child == trunkNode) {
                lockedNode = lockedChild;
            }
        });

        YT_VERIFY(lockedNode);
        return lockedNode;
    }

    void UnlockNode(
        TCypressNode* trunkNode,
        TTransaction* transaction,
        bool recursive,
        bool explicitOnly)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_ASSERT(trunkNode->IsTrunk());

        auto error = CheckUnlock(trunkNode, transaction, recursive, explicitOnly);
        error.ThrowOnError();

        ForEachSubtreeNode(trunkNode, transaction, recursive, [&] (TCypressNode* trunkChild) {
            if (IsUnlockRedundant(trunkChild, transaction, explicitOnly)) {
                return;
            }

            DoUnlockNode(trunkChild, transaction, explicitOnly);
        });
    }

    void UnlockNode(
        TCypressNode* trunkNode,
        TTransaction* transaction) override
    {
        UnlockNode(
            trunkNode,
            transaction,
            /*recursive*/ false,
            /*explicitOnly*/ true);
    }

    void DoUnlockNode(
        TCypressNode* trunkNode,
        NTransactionServer::TTransaction* transaction,
        bool explicitOnly)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(transaction);
        YT_VERIFY(!transaction->Locks().empty());

        // Nodes must be unbranched before locks are released (because unbranching uses them).
        // The effect of releasing locks must therefore be predicted without actually affecting them.
        // Make sure this prediction is consistent with what actually releasing locks does.

        auto strongestLockModeBefore = ELockMode::None;
        auto strongestLockModeAfter = ELockMode::None;
        for (auto lock : transaction->Locks()) {
            YT_ASSERT(lock->GetTransaction() == transaction);

            if (lock->GetTrunkNode() != trunkNode) {
                continue;
            }

            if (lock->GetState() != ELockState::Acquired) {
                continue;
            }

            auto lockMode = lock->Request().Mode;

            if (lockMode > strongestLockModeBefore) {
                strongestLockModeBefore = lockMode;
            }

            // This lock won't be destroyed and thus will affect the "after" mode.
            if (!ShouldRemoveLockOnUnlock(lock, explicitOnly) && lockMode > strongestLockModeAfter) {
                strongestLockModeAfter = lockMode;
            }

            if (strongestLockModeBefore == ELockMode::Exclusive &&
                strongestLockModeAfter == ELockMode::Exclusive)
            {
                // As strong as it gets.
                break;
            }
        }

        // Local unbranching may release the last reference and post foreign object removal.
        // Post the foreign unlock first so that the foreign snapshot reference is released before removal.
        if (trunkNode->IsExternal()) {
            PostUnlockForeignNodeRequest(trunkNode, transaction, explicitOnly);
        }

        // Again, the order is crucial: first unbranch (or update) nodes, then destroy locks.

        if (strongestLockModeBefore != strongestLockModeAfter) {
            RemoveOrUpdateNodesOnLockModeChange(trunkNode, transaction, strongestLockModeBefore, strongestLockModeAfter);
        }

        RemoveTransactionNodeLocks(trunkNode, transaction, explicitOnly);

        YT_TLOG_DEBUG("Node explicitly unlocked")
            .With("NodeId", trunkNode->GetId())
            .With("TransactionId", transaction->GetId());

        CheckPendingLocks(trunkNode);
    }

    void RemoveTransactionNodeLocks(
        TCypressNode* trunkNode,
        NTransactionServer::TTransaction* transaction,
        bool explicitOnly)
    {
        if (trunkNode->LockingState().IsEmpty()) {
            return;
        }

        auto isLockRelevant = [&] (TLock* l) { return l->GetTransaction() == transaction; };

        auto maybeRemoveLock = [&] (TLock* lock) {
            YT_ASSERT(lock->GetTrunkNode() == trunkNode);
            if (isLockRelevant(lock) && ShouldRemoveLockOnUnlock(lock, explicitOnly)) {
                DoRemoveLock(lock, false /*resetEmptyLockingState*/);
            }
        };

        auto& acquiredLocks = trunkNode->MutableLockingState()->AcquiredLocks;
        for (auto it = acquiredLocks.begin(); it != acquiredLocks.end(); ) {
            auto lock = *it++; // Removing a lock invalidates the iterator.
            maybeRemoveLock(lock);
        }

        auto& pendingLocks = trunkNode->MutableLockingState()->PendingLocks;
        for (auto it = pendingLocks.begin(); it != pendingLocks.end(); ) {
            auto lock = *it++; // Removing a lock invalidates the iterator.
            maybeRemoveLock(lock);
        }

        auto nodeFullyUnlocked =
            std::find_if(acquiredLocks.begin(), acquiredLocks.end(), isLockRelevant) == acquiredLocks.end();

        if (nodeFullyUnlocked) {
            transaction->LockedNodes().erase(trunkNode);
        }

        trunkNode->ResetLockingStateIfEmpty();
    }

    bool ShouldRemoveLockOnUnlock(TLock* lock, bool explicitOnly)
    {
        return !explicitOnly || !lock->GetImplicit();
    }

    // Returns the mode of the strongest lock among all of the descendants
    // (branches, subbranches, subsubbranches...) of the node.
    // NB: Doesn't distinguish ELockMode::None and ELockMode::Snapshot - returns
    // the latter even if there're no locks at all.
    // (This is because snapshot locks may lie arbitrarily deep without
    // affecting ancestors, and we want to avoid traversing the whole subtree.)
    ELockMode GetStrongestLockModeOfNestedTransactions(TCypressNode* trunkNode, TTransaction* transaction)
    {
        YT_VERIFY(transaction);

        auto nodeId = trunkNode->GetId();
        auto result = ELockMode::Snapshot;
        for (auto nestedTransaction : transaction->NestedTransactions()) {
            auto* branchedNode = FindNode(TVersionedNodeId(nodeId, nestedTransaction->GetId()));
            if (!branchedNode) {
                continue;
            }
            auto lockMode = branchedNode->GetLockMode();
            if (result < lockMode) {
                result = lockMode;

                if (result == ELockMode::Exclusive) {
                    // As strong as it gets.
                    return result;
                }
            }
        }

        return result;
    }

    //! Patches the version tree of the #trunkNode, performing modifications
    //! necessary when the lock mode of the branch corresponding to #transaction
    //! is about to be changed.
    /*!
     *  The lock mode change may happen:
     *    - when someone explicitly unlocks a node;
     *    - on transaction abort.
     *
     *  In either case it may be necessary:
     *    - to unbranch the branch created by #transaction or
     *    - to update that branch's lock mode;
     *    - to unbranch branches created by #transaction's ancestors or
     *    - to update those branches' lock modes.
     *
     *  In the case of an explicit unlock, the need to perform the patch-up is self-evident.
     *  In the case of transaction abort, the need for the patch-up is argued in YT-10796.
     */
    void RemoveOrUpdateNodesOnLockModeChange(
        TCypressNode* trunkNode,
        NTransactionServer::TTransaction* transaction,
        ELockMode strongestLockModeBefore,
        ELockMode strongestLockModeAfter)
    {
        auto mustUnbranchThisNode = strongestLockModeAfter <= ELockMode::None;
        auto mustUpdateThisNode = !mustUnbranchThisNode;
        auto mustUnbranchAboveNodes = strongestLockModeAfter <= ELockMode::Snapshot && strongestLockModeBefore > ELockMode::Snapshot;
        auto mustUpdateAboveNodes = strongestLockModeAfter > ELockMode::Snapshot;

        auto strongestLockModeBelow = GetStrongestLockModeOfNestedTransactions(trunkNode, transaction);

        auto* branchedNode = GetNode(TVersionedNodeId{trunkNode->GetId(), transaction->GetId()});
        YT_VERIFY(branchedNode->GetLockMode() != ELockMode::None);

        auto newLockMode = strongestLockModeAfter;
        if (strongestLockModeBelow > ELockMode::Snapshot) {
            newLockMode = std::max(newLockMode, strongestLockModeBelow);

            mustUnbranchThisNode = false;
            mustUnbranchAboveNodes = false;

            if (branchedNode->GetLockMode() == newLockMode) {
                mustUpdateThisNode = false;
                mustUpdateAboveNodes = false;
            } else {
                mustUpdateThisNode = true;
                mustUpdateAboveNodes = true;
            }
        }

        TCompactSet<TCypressNode*, 8> unbranchedNodes;
        auto unbranchNode = [&] (TCypressNode* node) -> TCypressNode* {
            auto* originator = node->GetOriginator();
            auto* transaction = node->GetTransaction();

            DestroyBranchedNode(transaction, node);

            auto& branchedNodes = transaction->BranchedNodes();
            branchedNodes.EraseOrCrash(node);

            unbranchedNodes.insert(node);

            return originator;
        };
        YT_VERIFY(!mustUnbranchThisNode || !mustUpdateThisNode);

        // Store the originator before (maybe) unbranching.
        TCypressNode* newOriginator = branchedNode->GetOriginator();
        if (mustUnbranchThisNode) {
            YT_VERIFY(unbranchNode(branchedNode) == newOriginator);
        }

        if (mustUpdateThisNode) {
            YT_VERIFY(!mustUnbranchThisNode);
            branchedNode->SetLockMode(newLockMode);
        }

        YT_VERIFY(!mustUnbranchAboveNodes || !mustUpdateAboveNodes);
        if (mustUnbranchAboveNodes || mustUpdateAboveNodes) {
            // Process nodes above until another lock is met.
            for (auto* aboveNode = newOriginator; aboveNode != trunkNode; ) {
                // Make sure to get the originator of the current node *before* it's unbranched.
                auto* nextOriginator = aboveNode->GetOriginator();

                auto* aboveNodeTransaction = aboveNode->GetTransaction();
                if (aboveNodeTransaction->LockedNodes().contains(trunkNode)) {
                    break;
                }

                auto strongestLockModeBelow = GetStrongestLockModeOfNestedTransactions(trunkNode, aboveNodeTransaction);

                auto updateNode = [&] {
                    aboveNode->SetLockMode(strongestLockModeBelow == ELockMode::Snapshot
                        ? strongestLockModeBelow = ELockMode::None
                        : strongestLockModeBelow);
                };

                if (mustUpdateAboveNodes) {
                    updateNode();
                }

                if (mustUnbranchAboveNodes) {
                    // Be careful: it's not always possible to continue unbranching - some sibling may have a branch.
                    if (strongestLockModeBelow <= ELockMode::Snapshot) {
                        newOriginator = unbranchNode(aboveNode);
                    } else {
                        // Switch to updating.
                        updateNode();
                        mustUnbranchAboveNodes = false;
                        mustUpdateAboveNodes = true;
                    }
                }

                aboveNode = nextOriginator;
            }
        }

        if (!unbranchedNodes.empty()) {
            // Nested arbitrarily deeply in the transaction tree, there may lie
            // snapshot-locked branched nodes referencing the nodes we've unbranched
            // as its originator. We must update these references to avoid dangling pointers.
            auto* newOriginatorTransaction = newOriginator->GetTransaction();

            // NB: locks are released later and don't reference branches
            // directly. So it's safe to consult them even after unbranching.
            const auto& lockingState = trunkNode->LockingState();

            VisitTransactionTree(
                newOriginatorTransaction
                    ? newOriginatorTransaction
                    : transaction->GetTopmostTransaction(),
                [&] (TTransaction* t) {
                    // This check can be replaced by checking lock mode of the branch
                    // instead (see YT_VERIFY below). But profiling showed that this
                    // is significantly faster (in some scenarios, at least).
                    if (lockingState.HasSnapshotLock(t)) {
                        // NB: This won't find unbranched nodes.
                        auto* branchedNode = FindNode(TVersionedNodeId(
                            trunkNode->GetId(),
                            t->GetId()));

                        if (branchedNode) {
                            YT_VERIFY(branchedNode->GetLockMode() == ELockMode::Snapshot);
                            auto* branchedNodeOriginator = branchedNode->GetOriginator();
                            if (unbranchedNodes.count(branchedNodeOriginator) != 0) {
                                branchedNode->SetOriginator(newOriginator);
                            }
                        }
                    }
                });
        }
    }

    //! Traverses a transaction tree. The root transaction does not have to be topmost.
    template <NMpl::CInvocable<void(TTransaction*)> F>
    void VisitTransactionTree(TTransaction* rootTransaction, F&& processTransaction)
    {
        // BFS queue.
        TCompactQueue<TTransaction*, 64> queue;
        queue.Push(rootTransaction);

        while (!queue.Empty()) {
            auto* transaction = queue.Pop();

            for (auto transaction : transaction->NestedTransactions()) {
                queue.Push(transaction);
            }

            processTransaction(transaction);
        }
    }

    //! Destroys a single branched node.
    void DestroyBranchedNode(
        TTransaction* transaction,
        TCypressNode* branchedNode)
    {
        YT_ASSERT(branchedNode->GetTransaction() == transaction);

        const auto& objectManager = Bootstrap_->GetObjectManager();

        const auto& handler = GetHandler(branchedNode);

        auto* trunkNode = branchedNode->GetTrunkNode();
        auto branchedNodeId = branchedNode->GetVersionedId();

        MaybeSetUnreachable(handler, branchedNode);

        // Drop the implicit reference to the originator.
        objectManager->UnrefObject(trunkNode);

        if (branchedNode->GetLockMode() != ELockMode::Snapshot) {
            // Cleanup the branched node.
            auto* originatingNode = branchedNode->GetOriginator();
            handler->Unbranch(originatingNode, branchedNode);
        }

        // Remove the node.
        handler->Zombify(branchedNode);
        handler->Destroy(branchedNode);
        NodeMap_.Remove(branchedNodeId);

        YT_TLOG_DEBUG("Branched node removed")
            .With("NodeId", branchedNodeId);
    }

    TCreateLockResult CreateLock(
        TCypressNode* trunkNode,
        NTransactionServer::TTransaction* transaction,
        const TLockRequest& request,
        bool waitable,
        TLockId lockIdHint) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_ASSERT(trunkNode->IsTrunk());
        YT_VERIFY(transaction);
        YT_VERIFY(request.Mode != ELockMode::None);

        // COMPAT(shakurov)
        if (GetDynamicConfig()->EnableSequoiaNodeStateValidationInCreateLock) {
            TCypressNode* originatingNode = nullptr;
            for (auto* t = transaction; !originatingNode; t = t->GetParent()) {
                originatingNode = FindNode(trunkNode, t);
                if (!t) {
                    break;
                }
            }
            if (originatingNode && IsNativeSequoiaNode(originatingNode) && originatingNode->MutableSequoiaProperties()) {
                // TODO(shakurov): consider turning this into an alert after protecting from this via a ground table lock.
                // (Snapshot-locking a node should probably take a shared-read lock on the (nodeId, progenitorTransactionId) row in TNodeIdToPath.)
                if (originatingNode->MutableSequoiaProperties()->Tombstone) {
                    YT_TLOG_DEBUG("Attempted to lock a tombstoned Sequoia node")
                        .With("NodeId", GetObjectId(trunkNode).ObjectId)
                        .With("TransactionId", GetObjectId(transaction));
                    THROW_ERROR_EXCEPTION(
                        NSequoiaClient::EErrorCode::SequoiaRetriableError,
                        "Attempted to lock a tombstoned Sequoia node")
                        .With("node_id", GetObjectId(trunkNode).ObjectId)
                        .With("transaction_id", GetObjectId(transaction));
                }

                if (originatingNode->MutableSequoiaProperties()->BeingCreated) {
                    YT_TLOG_DEBUG("Attempted to lock a Sequoia node that is being created")
                        .With("NodeId", GetObjectId(trunkNode).ObjectId)
                        .With("TransactionId", GetObjectId(transaction));
                    THROW_ERROR_EXCEPTION(
                        NSequoiaClient::EErrorCode::SequoiaRetriableError,
                        "Attempted to lock a Sequoia node that is being created")
                        .With("node_id", GetObjectId(trunkNode).ObjectId)
                        .With("transaction_id", GetObjectId(transaction));
                }
            }
        }

        // Try to lock without waiting in the queue.
        auto checkResult = CheckLock(
            trunkNode,
            transaction,
            request,
            /*recursive*/ false);

        return Visit(std::move(checkResult),
            // Is it OK?
            [&] (TCheckLockSuccess) -> TCreateLockResult {
                auto* lock = DoCreateLock(trunkNode, transaction, request, false, lockIdHint);
                auto* branchedNode = DoAcquireLock(lock);
                return {lock, branchedNode};
            },
            [&] (TCheckLockErrorConflict error) -> TCreateLockResult {
                // Should we wait?
                if (!waitable ||
                    (!GetDynamicConfig()->CheckPendingLocksAfterPrelockRelease &&
                        error.Error.GetCode() == NSequoiaClient::EErrorCode::SequoiaRetriableError))
                {
                    THROW_ERROR std::move(error).Error;
                }
                // Will wait.
                return {DoCreateLock(trunkNode, transaction, request, false, lockIdHint), nullptr};
            },
            [&] (TCheckLockErrorTooManyLocks error) -> TCreateLockResult {
                THROW_ERROR std::move(error).Error;
            },
            [&] (TCheckLockErrorInvalidLockRequest error) -> TCreateLockResult {
                // TODO(ivpiskarev): disable waiting by default
                if (!waitable) {
                    THROW_ERROR std::move(error).Error;
                }
                return {DoCreateLock(trunkNode, transaction, request, false, lockIdHint), nullptr};
            });
    }

    void SetModified(TCypressNode* node, EModificationType modificationType) override
    {
        node->SetModified(modificationType);

        YT_LOG_ACCESS(
            node->GetId(),
            GetNodePath(node->GetTrunkNode(), node->GetTransaction()),
            node->GetTransaction(),
            "Revise",
            {
                {"revision_type", FormatEnum(modificationType)},
                {"revision", ToString(node->GetRevision())}
            });
    }

    void SetAccessed(TCypressNode* trunkNode) override
    {
        VerifyPersistentStateRead();

        YT_ASSERT(trunkNode->IsTrunk());

        if (auto* mutationContext = TryGetCurrentMutationContext()) {
            UpdateAccessTimeAndCounter(trunkNode, mutationContext->GetTimestamp(), 1);
        } else {
            AccessTracker_->SetAccessed(trunkNode);
        }
    }

    void SetTouched(TCypressNode* trunkNode) override
    {
        VerifyPersistentStateRead();

        YT_ASSERT(trunkNode->IsTrunk());

        if (!trunkNode->TryGetExpirationTimeoutProperties()) {
            return;
        }

        if (auto* mutationContext = TryGetCurrentMutationContext()) {
            UpdateTouchTime(trunkNode, mutationContext->GetTimestamp());
        } else {
            AccessTracker_->SetTouched(trunkNode);
        }
    }

    void SetExpirationTime(TCypressNode* node, TSetExpiration<TInstant> time) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasMutationContext());

        auto oldExpirationTimeProperties = node->GetExpirationTimePropertiesView();

        Visit(time,
            [&] (TInstant time) {
                auto* user = Bootstrap_->GetSecurityManager()->GetAuthenticatedUser();
                auto* context = GetCurrentMutationContext();
                auto armingTime = context->GetTimestamp();

                auto expirationTimeProperties = TCypressNode::TExpirationTimePropertiesPtr(
                    std::in_place, TUserPtr(user), time, armingTime);
                node->SetExpirationTimeProperties(std::move(expirationTimeProperties));
            },
            [&] (TSetExpirationResetTime) {
                auto* context = GetCurrentMutationContext();

                auto expirationTimeProperties = TCypressNode::TExpirationTimePropertiesPtr(
                    std::in_place, context->GetTimestamp());

                node->SetExpirationTimeProperties(std::move(expirationTimeProperties));
            },
            [&] (TRemoveExpiration) {
                node->RemoveExpirationTimeProperties();
            });

        if (node->IsTrunk()) {
            Bootstrap_->GetExpirationTracker()
                ->OnNodeExpirationTimeUpdated(node, std::move(oldExpirationTimeProperties));
        } // Otherwise the tracker will be notified when and if the node is merged in.
    }

    void MergeExpirationTime(TCypressNode* originatingNode, TCypressNode* branchedNode) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto oldExpirationTime = originatingNode->GetExpirationTimePropertiesView();
        originatingNode->MergeExpirationTimeProperties(branchedNode);


        if (originatingNode->IsTrunk()) {
            Bootstrap_->GetExpirationTracker()->OnNodeExpirationTimeUpdated(originatingNode, std::move(oldExpirationTime));
        }
    }

    void SetExpirationTimeout(TCypressNode* node, TSetExpiration<TDuration> timeout) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasMutationContext());

        auto oldExpirationTimeoutProperties = node->GetExpirationTimeoutPropertiesView();

        Visit(timeout,
            [&] (TDuration timeout) {
                auto* user = Bootstrap_->GetSecurityManager()->GetAuthenticatedUser();
                auto* context = GetCurrentMutationContext();
                auto armingTime = context->GetTimestamp();

                auto expirationTimeoutProperties = TCypressNode::TExpirationTimeoutPropertiesPtr(
                    std::in_place, TUserPtr(user), timeout, armingTime);

                node->SetExpirationTimeoutProperties(std::move(expirationTimeoutProperties));

                if (node->IsTrunk() && !node->GetTouchTime()) {
                    auto* context = GetCurrentMutationContext();
                    node->SetTouchTime(context->GetTimestamp());
                }

                // NB: Touch time should not be updated here. This might've been
                // suppressed. Otherwise the node will be touched as usual (as part
                // of Invoke).
            },
            [&] (TSetExpirationResetTime) {
                auto* context = GetCurrentMutationContext();

                auto expirationTimeoutProperties = TCypressNode::TExpirationTimeoutPropertiesPtr(
                    std::in_place, context->GetTimestamp());

                node->SetExpirationTimeoutProperties(std::move(expirationTimeoutProperties));

                if (node->IsTrunk()) {
                    node->SetTouchTime(TInstant::Zero());
                }
            },
            [&] (TRemoveExpiration) {
                node->RemoveExpirationTimeoutProperties();

                if (node->IsTrunk()) {
                    node->SetTouchTime(TInstant::Zero());
                }
            });

        if (node->IsTrunk()) {
            Bootstrap_->GetExpirationTracker()->OnNodeExpirationTimeoutUpdated(
                node, std::move(oldExpirationTimeoutProperties));
        } // Otherwise the tracker will be notified when and if the node is merged in.
    }

    void MergeExpirationTimeout(TCypressNode* originatingNode, TCypressNode* branchedNode) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto oldExpirationTimeoutProperties = originatingNode->GetExpirationTimeoutPropertiesView();

        originatingNode->MergeExpirationTimeoutProperties(branchedNode);

        if (originatingNode->IsTrunk()) {
            // Touching a node upon merging is not suppressible by design.
            // NB: Changing this requires tracking touch time for branched nodes.
            if (originatingNode->TryGetExpirationTimeoutProperties()) {
                auto* context = GetCurrentMutationContext();
                YT_VERIFY(context);
                originatingNode->SetTouchTime(context->GetTimestamp());
            } else {
                YT_VERIFY(HasMutationContext());
                originatingNode->SetTouchTime(TInstant::Zero());
            }
        }

        if (originatingNode->IsTrunk()) {
            Bootstrap_->GetExpirationTracker()
                ->OnNodeExpirationTimeoutUpdated(originatingNode, std::move(oldExpirationTimeoutProperties));
        }
    }

    TSubtreeNodes ListSubtreeNodes(
        TCypressNode* trunkNode,
        TTransaction* transaction,
        bool includeRoot) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_ASSERT(trunkNode->IsTrunk());

        TSubtreeNodes result;
        ListSubtreeNodes(trunkNode, transaction, includeRoot, [] (TCypressNode*) { return true; }, &result);
        return result;
    }

    TSubtreeNodes ListBranchedSubtreeNodes(
        TCypressNode* trunkNode,
        TTransaction* transaction,
        bool includeRoot = true)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TSubtreeNodes result;
        ListSubtreeNodes(
            trunkNode,
            transaction,
            includeRoot,
            [&] (TCypressNode* trunkNode) -> bool {
                return FindNode(trunkNode, transaction);
            },
            &result);
        return result;
    }

    void SetUnreachableSubtreeNodes(
        TCypressNode* trunkNode,
        TTransaction* transaction) override
    {
        for (auto* node : ListBranchedSubtreeNodes(trunkNode, transaction)) {
            const auto& handler = GetHandler(node);
            handler->SetUnreachable(GetVersionedNode(node, transaction));
        }
    }

    void SetReachableSubtreeNodes(
        TCypressNode* trunkNode,
        TTransaction* transaction,
        bool includeRoot = true) override
    {
        for (auto* node : ListBranchedSubtreeNodes(trunkNode, transaction, includeRoot)) {
            const auto& handler = GetHandler(node);
            handler->SetReachable(GetVersionedNode(node, transaction));
        }
    }

    bool IsOrphaned(TCypressNode* trunkNode) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_ASSERT(trunkNode->IsTrunk());

        if (IsSequoiaId(trunkNode->GetId())) {
            return false;
        }

        auto* currentNode = trunkNode;
        while (true) {
            if (!IsObjectAlive(currentNode)) {
                return true;
            }
            if (currentNode == RootNode_ || currentNode->GetType() == EObjectType::PortalExit) {
                return false;
            }
            currentNode = currentNode->GetParent();
        }
    }


    TCypressNodeList GetNodeOriginators(
        TTransaction* transaction,
        TCypressNode* trunkNode) override
    {
        VerifyPersistentStateRead();

        YT_ASSERT(trunkNode->IsTrunk());

        // Fast path.
        if (!transaction) {
            return TCypressNodeList(1, trunkNode);
        }

        // Slow path.
        TCypressNodeList result;
        auto* currentNode = GetVersionedNode(trunkNode, transaction);
        while (currentNode) {
            result.push_back(currentNode);
            currentNode = currentNode->GetOriginator();
        }

        return result;
    }

    TCypressNodeList GetNodeReverseOriginators(
        TTransaction* transaction,
        TCypressNode* trunkNode) override
    {
        VerifyPersistentStateRead();

        YT_ASSERT(trunkNode->IsTrunk());

        auto result = GetNodeOriginators(transaction, trunkNode);
        std::reverse(result.begin(), result.end());
        return result;
    }

    const TResolveCachePtr& GetResolveCache() const override
    {
        return ResolveCache_;
    }

    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(Node, TCypressNode);
    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(Lock, TLock);
    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(Shard, TCypressShard);
    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(AccessControlObject, TAccessControlObject);
    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(AccessControlObjectNamespace, TAccessControlObjectNamespace);

    TAccessControlObjectNamespace* CreateAccessControlObjectNamespace(
        const std::string& name,
        TObjectId hintId = NullObjectId) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        ValidateAccessControlObjectNamespaceName(name);

        if (FindAccessControlObjectNamespaceByName(name)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::AlreadyExists,
                "Access control object namespace %Qv already exists",
                name);
        }

        auto objectManager = Bootstrap_->GetObjectManager();
        auto id = objectManager->GenerateId(EObjectType::AccessControlObjectNamespace, hintId);

        auto objectHolder = TPoolAllocator::New<TAccessControlObjectNamespace>(id);
        objectHolder->SetName(name);
        const auto& securityManager = Bootstrap_->GetSecurityManager();
        auto* user = securityManager->GetAuthenticatedUser();
        objectHolder->Acd().SetOwner(user);
        auto* object = AccessControlObjectNamespaceMap_.Insert(id, std::move(objectHolder));

        RegisterAccessControlObjectNamespace(object);

        // Make the fake reference.
        YT_VERIFY(object->RefObject() == 1);

        YT_TLOG_DEBUG("Access control object namespace registered")
            .With("Id", object->GetId())
            .With("Name", object->GetName());

        return object;
    }

    TAccessControlObjectNamespace* FindAccessControlObjectNamespaceByName(
        const std::string& name) const override
    {
        VerifyPersistentStateRead();

        auto it = NameToAccessControlObjectNamespaceMap_.find(name);
        return it == NameToAccessControlObjectNamespaceMap_.end() ? nullptr : it->second;
    }

    void ZombifyAccessControlObjectNamespace(TAccessControlObjectNamespace* object) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        YT_VERIFY(!IsObjectAlive(object));
        YT_VERIFY(object->Members().empty());

        UnregisterAccessControlObjectNamespace(object);

        YT_TLOG_DEBUG("Access control object namespace unregistered")
            .With("Id", object->GetId())
            .With("Name", object->GetName());
    }

    int GetAccessControlObjectNamespaceCount() const override
    {
        return ssize(NameToAccessControlObjectNamespaceMap_);
    }

    void RegisterAccessControlObjectNamespace(TAccessControlObjectNamespace* object)
    {
        YT_VERIFY(NameToAccessControlObjectNamespaceMap_.emplace(object->GetName(), object).second);
    }

    void UnregisterAccessControlObjectNamespace(TAccessControlObjectNamespace* object)
    {
        YT_VERIFY(NameToAccessControlObjectNamespaceMap_.erase(object->GetName()) == 1);
    }

    TAccessControlObject* CreateAccessControlObject(
        const std::string& name,
        const std::string& namespace_,
        TObjectId hintId = NullObjectId) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        ValidateAccessControlObjectName(name);

        auto* namespaceObject = FindAccessControlObjectNamespaceByName(namespace_);
        if (!namespaceObject) {
            THROW_ERROR_EXCEPTION(
                "Access control object namespace %Qv not found",
                namespace_);
        }

        if (namespaceObject->FindMember(name)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::AlreadyExists,
                "Access control object %Qv/%Qv already exists",
                namespaceObject->GetName(),
                name);
        }

        auto objectManager = Bootstrap_->GetObjectManager();
        auto id = objectManager->GenerateId(EObjectType::AccessControlObject, hintId);

        auto objectHolder = TPoolAllocator::New<TAccessControlObject>(id);
        objectHolder->SetName(name);
        objectHolder->Namespace() = TAccessControlObjectNamespacePtr(namespaceObject);
        const auto& securityManager = Bootstrap_->GetSecurityManager();
        auto* user = securityManager->GetAuthenticatedUser();
        objectHolder->Acd().SetOwner(user);
        objectHolder->PrincipalAcd().SetOwner(user);
        auto* object = AccessControlObjectMap_.Insert(id, std::move(objectHolder));

        namespaceObject->RegisterMember(object);

        // Make the fake reference.
        YT_VERIFY(object->RefObject() == 1);

        YT_TLOG_DEBUG("Access control object registered")
            .With("Id", object->GetId())
            .With("Namespace", namespaceObject->GetName())
            .With("Name", object->GetName());

        return object;
    }

    void ZombifyAccessControlObject(TAccessControlObject* object) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        YT_VERIFY(!IsObjectAlive(object));

        auto& namespaceObject = object->Namespace();
        namespaceObject->UnregisterMember(object);

        YT_TLOG_DEBUG("Access control object unregistered")
            .With("Id", object->GetId())
            .With("Namespace", namespaceObject->GetName())
            .With("Name", object->GetName());

        namespaceObject.Reset();
    }

    TYPath ComputeEffectiveLinkNodeTargetPath(const TLinkNode* linkNode) const override
    {
        // COMPAT(shakurov)
        if (!GetDynamicConfig()->EnableIntraCellCrossShardLinks) {
            return ComputeEffectiveLinkNodeTargetPathCompat(linkNode);
        }

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        auto targetPath = linkNode->GetTargetPath();

        if (multicellManager->IsPrimaryMaster()) {
            return targetPath;
        }

        auto linkNodeShard = linkNode->GetTrunkNode()->GetShard();
        if (!linkNodeShard) {
            return targetPath;
        }

        auto linkNodeShardRoot = linkNodeShard->GetRoot();
        if (!IsObjectAlive(linkNodeShardRoot)) {
            THROW_ERROR_EXCEPTION("Root node of shard is not alive; shard is probably being destroyed");
        }

        if (linkNodeShardRoot->GetType() != EObjectType::PortalExit) {
            YT_VERIFY(linkNodeShardRoot == GetRootNode());
            // The link belongs to the root shard. At secondary master, simply
            // allow it to point wherever it wants (e.g. to support links in //sys).
            return targetPath;
        }

        for (auto [shardId, shard] : ShardMap_) {
            if (!IsObjectAlive(shard)) {
                continue;
            }

            auto shardRoot = shard->GetRoot();
            if (!IsObjectAlive(shardRoot)) {
                continue;
            }

            if (shardRoot->GetType() != EObjectType::PortalExit) {
                // The case of a the root node has been handled at the top.
                continue;
            }

            const auto* portalExit = shardRoot->As<TPortalExitNode>();
            auto optionalSuffix = NYPath::TryComputeYPathSuffix(targetPath, portalExit->GetPath());
            if (!optionalSuffix) {
                continue;
            }

            return FromObjectId(portalExit->GetId()) + *optionalSuffix;
        }

        // No need to validate that object is from this cell.
        if (GetDynamicConfig()->EnableCrossCellLinks) {
            return targetPath;
        }

        NYPath::TTokenizer tokenizer(targetPath);
        tokenizer.Advance();
        auto token = tokenizer.GetToken();
        if (token.StartsWith(ObjectIdPathPrefix)) {
            TStringBuf objectIdString(token.begin() + ObjectIdPathPrefix.length(), token.end());
            TObjectId objectId;
            if (TObjectId::FromString(objectIdString, &objectId) &&
                CellTagFromId(objectId) == multicellManager->GetCellTag())
            {
                return targetPath;
            }
        }

        THROW_ERROR_EXCEPTION("Cross-cell links are not supported")
            .With("link_node_id", linkNode->GetId())
            .With("link_target_path", targetPath);
    }

    TYPath ComputeEffectiveLinkNodeTargetPathCompat(const TLinkNode* linkNode) const
    {
        auto targetPath = linkNode->GetTargetPath();
        auto shard = linkNode->GetTrunkNode()->GetShard();

        if (!shard) {
            return targetPath;
        }

        auto shardRoot = shard->GetRoot();
        if (!IsObjectAlive(shardRoot)) {
            THROW_ERROR_EXCEPTION("Root node of shard is not alive; shard is probably being destroyed");
        }

        if (shardRoot->GetType() != EObjectType::PortalExit) {
            return targetPath;
        }

        const auto* portalExit = shardRoot->As<TPortalExitNode>();
        auto optionalSuffix = NYPath::TryComputeYPathSuffix(targetPath, portalExit->GetPath());
        if (!optionalSuffix) {
            THROW_ERROR_EXCEPTION("Link target path must start with %v",
                portalExit->GetPath());
        }

        return FromObjectId(portalExit->GetId()) + *optionalSuffix;
    }

    void ValidateNoExternalizedNodesOnRemovedMasters(const TCellTagSet& removedMasterCellTags) const override
    {
        YT_VERIFY(Bootstrap_->GetConfigManager()->GetConfig()->MulticellManager->Testing->AllowMasterCellRemoval);

        for (const auto& [_, node] : NodeMap_) {
            YT_TLOG_FATAL_IF(removedMasterCellTags.contains(node->GetExternalCellTag()), "Master cell with externalized table was removed")
                .With("CellTag", node->GetExternalCellTag())
                .With("TableId", node->GetId());
        }
    }

    DEFINE_SIGNAL_OVERRIDE(void(TCypressNode*), NodeCreated);

    TFuture<TYsonString> ComputeRecursiveResourceUsage(
        TCypressNode* trunkNode,
        TTransaction* transaction) override
    {
        return RecursiveResourceUsageCache_->GetOrPut(
            TVersionedNodeId(trunkNode->GetId(), GetObjectId(transaction)),
            [&] {
                auto visitor = New<TResourceUsageVisitor>(Bootstrap_, trunkNode, transaction);
                return visitor->Run();
            });
    }

    void UpdateGroundUpdateQueueManagerSequenceNumber(
        TCypressNode* node,
        i64 sequenceNumber) override
    {
        // TODO: replace all alerts with EmplaceOrCrashes, verifies, etc.

        if (sequenceNumber < 0) {
            return;
        }

        const auto& nodeId = node->GetVersionedId();

        auto [nodeIt, inserted] = NodeIdToGroundUpdateQueueManagerSequenceNumbers_.emplace(nodeId, sequenceNumber);
        if (inserted) {
            auto [it, nodeInserted] = GroundUpdateQueueManagerSequenceNumberToNodeIds_[sequenceNumber].insert(nodeId);
            if (!nodeInserted) {
                YT_TLOG_ALERT("Node was already present GroundUpdateQueueManagerSequenceNumberToNodeIds_, but not in NodeIdToGroundUpdateQueueManagerSequenceNumbers_")
                    .With("NodeId", nodeId)
                    .With("SequenceNumber", sequenceNumber);
            }
            YT_TLOG_DEBUG("Ground update queue manager sequence number inserted")
                .With("NodeId", nodeId)
                .With("SequenceNumber", sequenceNumber);
        } else {
            auto oldSequenceNumber = nodeIt->second;
            if (oldSequenceNumber < sequenceNumber) {
                if (oldSequenceNumber < 0) {
                    YT_TLOG_ALERT("Negative sequence number was found in NodeIdToGroundUpdateQueueManagerSequenceNumbers_")
                        .With("NodeId", nodeId)
                        .With("SequenceNumber", sequenceNumber);
                }
                auto sequenceNumberIt = GroundUpdateQueueManagerSequenceNumberToNodeIds_.find(oldSequenceNumber);
                if (sequenceNumberIt == GroundUpdateQueueManagerSequenceNumberToNodeIds_.end()) {
                    YT_TLOG_ALERT("Old sequence number was not present in GroundUpdateQueueManagerSequenceNumberToNodeIds_")
                        .With("NodeId", nodeId)
                        .With("SequenceNumber", oldSequenceNumber);
                } else {
                    auto& nodeIds = sequenceNumberIt->second;
                    if (!nodeIds.erase(nodeId)) {
                        YT_TLOG_ALERT("Old sequence number node is was not present in GroundUpdateQueueManagerSequenceNumberToNodeIds_")
                            .With("NodeId", nodeId)
                            .With("SequenceNumber", oldSequenceNumber);
                    }
                    if (nodeIds.empty()) {
                        GroundUpdateQueueManagerSequenceNumberToNodeIds_.erase(sequenceNumberIt);
                    }
                }

                auto [it, nodeInserted] = GroundUpdateQueueManagerSequenceNumberToNodeIds_[sequenceNumber].insert(nodeId);
                if (!nodeInserted) {
                    YT_TLOG_ALERT("Node was already present GroundUpdateQueueManagerSequenceNumberToNodeIds_, but not in NodeIdToGroundUpdateQueueManagerSequenceNumbers_")
                        .With("NodeId", nodeId)
                        .With("SequenceNumber", sequenceNumber);
                }

                nodeIt->second = sequenceNumber;
                YT_TLOG_DEBUG("Ground update queue manager sequence number updated")
                    .With("NodeId", nodeId)
                    .With("SequenceNumber", sequenceNumber);
            } else {
                YT_TLOG_DEBUG("Node has a greater sequence number than a new one, keeping the old one")
                    .With("NodeId", nodeId)
                    .With("OldSequenceNumber", oldSequenceNumber)
                    .With("NewSequenceNumber", sequenceNumber);
            }
        }
    }

    void SetGroundUpdateQueueManagerSequenceNumberFromNode(
        TCypressNode* target,
        TCypressNode* source)
    {
        auto sequenceNumber = GetGroundUpdateQueueManagerSequenceNumber(source);
        UpdateGroundUpdateQueueManagerSequenceNumber(target, sequenceNumber);
    }

    void DrainGroundUpdateQueueManagerSequenceNumber(i64 sequenceNumber) override
    {
        while (!GroundUpdateQueueManagerSequenceNumberToNodeIds_.empty() &&
            GroundUpdateQueueManagerSequenceNumberToNodeIds_.begin()->first <= sequenceNumber)
        {
            auto sequenceNumberIt = GroundUpdateQueueManagerSequenceNumberToNodeIds_.begin();
            for (const auto& nodeId : sequenceNumberIt->second) {
                auto nodeIt = NodeIdToGroundUpdateQueueManagerSequenceNumbers_.find(nodeId);
                if (nodeIt == NodeIdToGroundUpdateQueueManagerSequenceNumbers_.end()) {
                    YT_TLOG_ALERT("Node was not present in GroundUpdateQueueManagerSequenceNumberToNodeIds_ on drain")
                        .With("NodeId", nodeId)
                        .With("SequenceNumber", sequenceNumberIt->first);
                    continue;
                }
                // Maybe this actually should already be a verify.
                if (nodeIt->second != sequenceNumberIt->first) {
                    YT_TLOG_ALERT("Node has different sequence numbers in different maps")
                        .With("NodeId", nodeId)
                        .With("NodeIdSequenceNumber", nodeIt->second)
                        .With("SequenceNumberSequenceNumber", sequenceNumberIt->first);
                    continue;
                }
                NodeIdToGroundUpdateQueueManagerSequenceNumbers_.erase(nodeIt);
            }
            GroundUpdateQueueManagerSequenceNumberToNodeIds_.erase(sequenceNumberIt);
        }
    }

    i64 GetGroundUpdateQueueManagerSequenceNumber(const TCypressNode* node) const override
    {
        auto it = NodeIdToGroundUpdateQueueManagerSequenceNumbers_.find(node->GetVersionedId());
        if (it == NodeIdToGroundUpdateQueueManagerSequenceNumbers_.end()) {
            // Could be optional.
            return -1;
        }

        return it->second;
    }

    void DestroyNodeBeingCreated(TVersionedNodeId versionedNodeId) override
    {
        DoDestroyNodeBeingCreated(versionedNodeId);
    }

private:
    friend class TNodeTypeHandler;
    friend class TLockTypeHandler;

    class TNodeMapTraits
    {
    public:
        explicit TNodeMapTraits(TCypressManager* owner);

        std::unique_ptr<TCypressNode> Create(TVersionedNodeId id) const;

    private:
        TCypressManager* const Owner_;
    };

    const TAccessTrackerPtr AccessTracker_;

    TResolveCachePtr ResolveCache_;

    NHydra::TEntityMap<TCypressNode, TNodeMapTraits> NodeMap_;
    NHydra::TEntityMap<TLock> LockMap_;
    NHydra::TEntityMap<TCypressShard> ShardMap_;
    NHydra::TEntityMap<TAccessControlObject> AccessControlObjectMap_;
    NHydra::TEntityMap<TAccessControlObjectNamespace> AccessControlObjectNamespaceMap_;

    using TNameToAccessControlObjectNamespace = THashMap<std::string, TAccessControlObjectNamespace*>;
    TNameToAccessControlObjectNamespace NameToAccessControlObjectNamespaceMap_;

    std::unique_ptr<TEnumIndexedArray<NObjectClient::EObjectType, INodeTypeHandlerPtr>> TypeToHandler_;

    TNodeId RootNodeId_;
    TCypressMapNode* RootNode_ = nullptr;

    TCypressShardId RootShardId_;
    TCypressShard* RootShard_ = nullptr;

    using TRecursiveResourceUsageCache = TSyncExpiringCache<TVersionedNodeId, TFuture<TYsonString>>;
    const TIntrusivePtr<TRecursiveResourceUsageCache> RecursiveResourceUsageCache_;

    // COMPAT(h0pless): FixSchemaDivergence.
    bool RecalculateSchemas_ = false;

    // COMPAT(h0pless): FixSecurityTagsMessingWithChunkListStructure.
    bool ResetUpdateModeOnTrunkNodesAndInferSecurityTagsUpdateMode_ = false;

    //                                         ⡀       ⠈
    //                           ⢀           ⣀⣤⣤⣤⣀                     ⠰
    //                             ⢀⡀      ⣠⡿⠋⠁⡀ ⠙⢷⣄
    //        ⠰           ⢀        ⠂     ⢀⣴⠟   ⣧   ⠙⢷⣄⡀     ⢀
    //                               ⣀⣠⣤⡶⠟⠁⣾⡏⢣⡀⢻⣦⣀   ⠉⠛⠶⣄   ⠃
    //                             ⣠⡿⠋⠉⠁   ⠘⣧⡀⠙⢬⡻⣿⣷⡀⢐⣶⣦⡀⠸⣇
    //                            ⣰⡟⠁        ⠙⠲⢦⣄⣸⡟⠉⠉⠉⠙⢻⣆⢻⣮
    //              ⠒           ⣀⣼⠿⡄⠈         ⡀⢻⡆  ⠤   ⠙⢷⣿⣦
    //                    ⠈   ⢀⣴⡿⠋⠁⠈  ⢀   ⢤⣤⣄ ⠹⣼⣧       ⠠⠉⠙
    //                       ⣤⣼⣯⠉            ⠉⢷⣆⣾⣿⡄        ⠄
    //    ⢀                 ⣾⢏⠉⠉                 ⠹⡎⢿⣧        ⠃
    //        ⠘     ⠉  ⠠   ⣾⣷                      ⠙⠈⣿
    // ⠆                  ⢿⣻                       ⡀ ⢸⡏
    //                   ⢀⡼⣷                         ⠘⢷⡀
    //                   ⣿⣴                      ⡅ ⠆ ⠈⣿⡀
    //                   ⢸⣷⣶ ⠁          ⡀⠈⠠  ⠒⣒⠒⠦⢤⣄⣄⣻⡇      ⢀⡀     ⡀
    //                   ⣾⢃⣴                      ⠛⠛⠷⣬⡙⢻⣿⣄     ⠈   ⠄      ⠐
    //      ⢸⡿⣧         ⠈⣿⡎⣿             ⠛⠋⢉⣁⡀    ⠒⠛⢋⣫⠽⠟⠛⢛⣛⣛⣳⣶⢾⣤⡀
    //      ⠈⢷⡘⣧⣀⣀⡀⣄   ⣺⡾⠋ ⠉       ⣉⠥⠂⢀⣠⡾⠿⠶    ⣀⠤⢚⣩⣤⠴⠾⠛⠛⠋⠉⠙⠛⠻⠿⣝⣷⡀
    //       ⠈⠳⣌⠻⣯⣻⡟⢷⡶⣿⠋⢳⡤⠶        ⣤⣶⠞⠋   ⢀⣀⠴⢀⣨⡴⠞⠋⠁           ⠈⠻⢿⡄
    //         ⣟⠳⣬⡻⣿⣆⠹⠄  ⠆    ⠉⠑ ⠔⠚⡏    ⠤⠒⣉⣤⠶⠿⠛⠚⠓⠒⠶⢤⡀         ⢀⣠⡿⠁
    //      ⠐⠂  ⣤⡌⠻⣮⡙⠿⣦⣄⣀⡀   ⢰     ⠸  ⢀⣤⠶⠋⠁    ⢀⢀⣀⣠⣤⣤⣤⣤⣄⣀⣀⣤⣤⠶⠞⠋⠁
    //         ⣄   ⠈⠻⢦⣀⡉⠉⠻⠙⠁⠤⠬ ⠒ ⣀⣀⣤⡤⢾⠛⠳⠖⠒⢒⠶⠒⠒⠚⠛⠋⠉⠉
    //         ⠈  ⠈ ⠤ ⠉⠛⠛⠲⠶⠾⠶⠶⠾⠛⠛⠉⠁  ⠆

    // Maybe i64 should be enumed indexed vector.⠀⠀
    THashMap<TVersionedNodeId, i64> NodeIdToGroundUpdateQueueManagerSequenceNumbers_;
    // For removal.
    std::map<i64, THashSet<TVersionedNodeId>> GroundUpdateQueueManagerSequenceNumberToNodeIds_;

    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);


    void SaveKeys(NCellMaster::TSaveContext& context) const
    {
        NodeMap_.SaveKeys(context);
        LockMap_.SaveKeys(context);
        ShardMap_.SaveKeys(context);
        AccessControlObjectNamespaceMap_.SaveKeys(context);
        AccessControlObjectMap_.SaveKeys(context);
    }

    void SaveValues(NCellMaster::TSaveContext& context) const
    {
        using NYT::Save;

        NodeMap_.SaveValues(context);
        LockMap_.SaveValues(context);
        ShardMap_.SaveValues(context);
        AccessControlObjectNamespaceMap_.SaveValues(context);
        AccessControlObjectMap_.SaveValues(context);

        Save(context, NodeIdToGroundUpdateQueueManagerSequenceNumbers_);
        // Can be recomputed on after snapshot loaded.
        Save(context, GroundUpdateQueueManagerSequenceNumberToNodeIds_);
    }

    void LoadKeys(NCellMaster::TLoadContext& context)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        NodeMap_.LoadKeys(context);
        LockMap_.LoadKeys(context);
        ShardMap_.LoadKeys(context);
        AccessControlObjectNamespaceMap_.LoadKeys(context);
        AccessControlObjectMap_.LoadKeys(context);
    }

    void LoadValues(NCellMaster::TLoadContext& context)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        using NYT::Load;

        NodeMap_.LoadValues(context);
        LockMap_.LoadValues(context);
        ShardMap_.LoadValues(context);

        AccessControlObjectNamespaceMap_.LoadValues(context);
        for (auto [id, object] : AccessControlObjectNamespaceMap_) {
            if (!IsObjectAlive(object)) {
                continue;
            }
            RegisterAccessControlObjectNamespace(object);
        }

        AccessControlObjectMap_.LoadValues(context);
        for (auto [id, object] : AccessControlObjectMap_) {
            if (!IsObjectAlive(object)) {
                continue;
            }
            object->Namespace()->RegisterMember(object);
        }

        if ((context.GetVersion() > EMasterReign::KulenovClock && context.GetVersion() < EMasterReign::Start_26_1) ||
            context.GetVersion() > EMasterReign::KulenovClock_26_1)
        {
            Load(context, NodeIdToGroundUpdateQueueManagerSequenceNumbers_);
            Load(context, GroundUpdateQueueManagerSequenceNumberToNodeIds_);
        }

        if (context.GetVersion() < EMasterReign::FixSchemaDivergence_25_4) {
            RecalculateSchemas_ = true;
        }

        if (context.GetVersion() < EMasterReign::RerunUpdateModeMigration) {
            ResetUpdateModeOnTrunkNodesAndInferSecurityTagsUpdateMode_ = true;
        }

        // Don't call it like that as it will probably lead to snapshot divergence.
        // I'll do something better in the next pr.
        // ValidateGroundUpdateQueueManagerSequenceNumbersMaps();
    }

    void ValidateGroundUpdateQueueManagerSequenceNumbersMaps()
    {
        for (auto [nodeId, sequenceNumber] : NodeIdToGroundUpdateQueueManagerSequenceNumbers_) {
            auto it = GroundUpdateQueueManagerSequenceNumberToNodeIds_.find(sequenceNumber);
            if (it == GroundUpdateQueueManagerSequenceNumberToNodeIds_.end()) {
                YT_TLOG_ALERT("Sequence number is not present in sequence number to node id map")
                    .With("NodeId", nodeId)
                    .With("SequenceNumber", sequenceNumber);
                EmplaceOrCrash(GroundUpdateQueueManagerSequenceNumberToNodeIds_[sequenceNumber], nodeId);
            } else {
                if (it->second.insert(nodeId).second) {
                    YT_TLOG_ALERT("Node is not present in sequence number to node id map")
                        .With("NodeId", nodeId)
                        .With("SequenceNumber", sequenceNumber);
                }
            }
        }

        std::vector<i64> sequenceNumbersToErase;
        for (auto& [sequenceNumber, nodeIds] : GroundUpdateQueueManagerSequenceNumberToNodeIds_) {
            std::vector<TVersionedNodeId> nodeIdsToErase;
            for (auto nodeId : nodeIds) {
                auto it = NodeIdToGroundUpdateQueueManagerSequenceNumbers_.find(nodeId);
                if (it == NodeIdToGroundUpdateQueueManagerSequenceNumbers_.end()) {
                    YT_TLOG_ALERT("Node is not present in node id to sequence number map")
                        .With("NodeId", nodeId)
                        .With("SequenceNumber", sequenceNumber);
                    nodeIdsToErase.push_back(nodeId);
                } else {
                    auto correctSequenceNumber = it->second;
                    if (correctSequenceNumber != sequenceNumber) {
                        YT_TLOG_ALERT("Node has different sequence numbers in different maps")
                            .With("NodeId", nodeId)
                            .With("NodeIdToSequenceNumberSequenceNumber", correctSequenceNumber)
                            .With("SequenceNumberToNodeIdSequenceNumber", sequenceNumber);

                        // It was just emplaced in the code above;
                        auto sequenceNumberIt = GroundUpdateQueueManagerSequenceNumberToNodeIds_.find(correctSequenceNumber);
                        YT_VERIFY(sequenceNumberIt != GroundUpdateQueueManagerSequenceNumberToNodeIds_.end());
                        YT_VERIFY(sequenceNumberIt->second.contains(nodeId));
                        nodeIdsToErase.push_back(nodeId);
                    }
                }
            }

            for (auto nodeId : nodeIdsToErase) {
                nodeIds.erase(nodeId);
            }

            if (nodeIds.empty()) {
                sequenceNumbersToErase.push_back(sequenceNumber);
            }
        }

        for (auto sequenceNumber : sequenceNumbersToErase) {
            auto it = GroundUpdateQueueManagerSequenceNumberToNodeIds_.find(sequenceNumber);
            YT_VERIFY(it != GroundUpdateQueueManagerSequenceNumberToNodeIds_.end());
            YT_VERIFY(it->second.empty());
            GroundUpdateQueueManagerSequenceNumberToNodeIds_.erase(it);
        }
    }

    void Clear() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::Clear();

        NodeMap_.Clear();
        LockMap_.Clear();
        ShardMap_.Clear();

        AccessControlObjectNamespaceMap_.Clear();
        NameToAccessControlObjectNamespaceMap_.clear();

        AccessControlObjectMap_.Clear();

        RootNode_ = nullptr;
        RootShard_ = nullptr;

        RecursiveResourceUsageCache_->Clear();

        RecalculateSchemas_ = false;
    }

    void SetZeroState() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TCompositeAutomatonPart::SetZeroState();

        InitBuiltins();
    }

    void OnAfterSnapshotLoaded() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::OnAfterSnapshotLoaded();

        const auto& transactionManager = Bootstrap_->GetTransactionManager();

        YT_TLOG_INFO("Started initializing locks");
        for (auto [lockId, lock] : LockMap_) {
            if (!IsObjectAlive(lock)) {
                continue;
            }

            // Reconstruct iterators.
            if (lock->GetState() == ELockState::Acquired) {
                RegisterLock(lock);
            }
        }
        YT_TLOG_INFO("Finished initializing locks");

        YT_TLOG_INFO("Started initializing nodes");
        for (auto [nodeId, node] : NodeMap_) {
            // Reconstruct immediate ancestor sets.
            if (auto* parent = node->GetParent()) {
                InsertOrCrash(parent->ImmediateDescendants(), node);
            }

            // Reconstruct TrunkNode and Transaction.
            if (auto transactionId = node->GetVersionedId().TransactionId) {
                node->SetTrunkNode(GetNode(TVersionedNodeId(node->GetId())));
                node->SetTransaction(transactionManager->GetTransaction(transactionId));
            }

            // Compute originators.
            if (!node->IsTrunk()) {
                auto parentTransaction = node->GetTransaction()->GetParent();
                auto* originator = GetVersionedNode(node->GetTrunkNode(), parentTransaction);
                node->SetOriginator(originator);
            }

            // Reconstruct iterators.
            if (node->HasLockingState()) {
                auto* lockingState = node->MutableLockingState();

                for (auto it = lockingState->AcquiredLocks.begin(); it != lockingState->AcquiredLocks.end(); ++it) {
                    auto lock = *it;
                    lock->SetLockListIterator(it);
                }

                for (auto it = lockingState->PendingLocks.begin(); it != lockingState->PendingLocks.end(); ++it) {
                    auto lock = *it;
                    lock->SetLockListIterator(it);
                }
            }

            if (node->IsTrunk() && node->TryGetExpirationTimeProperties()) {
                Bootstrap_->GetExpirationTracker()->OnNodeExpirationTimeUpdated(node);
            }

            if (node->IsTrunk() && node->TryGetExpirationTimeoutProperties()) {
                Bootstrap_->GetExpirationTracker()->OnNodeExpirationTimeoutUpdated(node);
            }
        }
        YT_TLOG_INFO("Finished initializing nodes");

        InitBuiltins();

        // COMPAT(h0pless): FixSchemaDivergence.
        if (RecalculateSchemas_) {
            THashMap<TVersionedNodeId, TMasterTableSchemaId> nodeIdToSchemaId;
            THashMap<TCellTag, std::vector<TVersionedNodeId>> cellTagToNodeIds;
            for (auto [nodeId, node] : NodeMap_) {
                if (!node->IsExternal()) {
                    continue;
                }

                if (node->IsTrunk() && !IsObjectAlive(node)) {
                    continue;
                }

                // Chaos replicated tables are non-externalizeable.
                if (!IsTableType(node->GetType())) {
                    continue;
                }

                auto* table = node->As<TTableNode>();
                EmplaceOrCrash(nodeIdToSchemaId, table->GetVersionedId(), table->GetSchema()->GetId());
                cellTagToNodeIds[table->GetExternalCellTag()].push_back(table->GetVersionedId());
            }

            const auto& multicellManager = Bootstrap_->GetMulticellManager();
            auto sendRequestAndLog = [&] (TCellTag cellTag, NProto::TReqSetTableSchemas& req) {
                YT_TLOG_DEBUG("Sending SetTableSchemas request")
                    .With("DestinationCellTag", cellTag)
                    .With("RequestSize", req.subrequests_size());
                multicellManager->PostToMaster(req, cellTag);
            };

            for (auto& [_, nodeIds] : cellTagToNodeIds) {
                std::sort(nodeIds.begin(), nodeIds.end());
            }

            const auto maxBatchSize = 10000;
            for (auto it : GetSortedIterators(cellTagToNodeIds)) {
                auto cellTag = it->first;
                const auto& sortedNodeIds = it->second;
                YT_TLOG_DEBUG("Sending correct schemas")
                    .With("DestinationCellTag", cellTag)
                    .With("NodeCount", std::ssize(sortedNodeIds));

                auto batchSize = 0;
                NProto::TReqSetTableSchemas req;
                for (auto nodeId : sortedNodeIds) {
                    if (batchSize >= maxBatchSize) {
                        sendRequestAndLog(cellTag, req);
                        req.clear_subrequests();
                        batchSize = 0;
                    }

                    auto* subrequest = req.add_subrequests();
                    ToProto(subrequest->mutable_node_id(), nodeId.ObjectId);
                    ToProto(subrequest->mutable_transaction_id(), nodeId.TransactionId);

                    auto schemaId = GetOrCrash(nodeIdToSchemaId, nodeId);
                    ToProto(subrequest->mutable_schema_id(), schemaId);
                    ++batchSize;
                }

                if (batchSize > 0) {
                    sendRequestAndLog(cellTag, req);
                }
            }
        }
    }

    void CheckInvariants() override
    {
        TMasterAutomatonPart::CheckInvariants();

        const auto& garbageCollector = Bootstrap_->GetObjectManager()->GetGarbageCollector();

        auto nodeRefCounters = ComputeNodeRefCounters();

        THashMap<TTransactionId, TBranchedNodeSet> transactionToBranchedNodes;
        for (auto [transactionId, transaction] : Bootstrap_->GetTransactionManager()->Transactions()) {
            transactionToBranchedNodes[transactionId] = transaction->BranchedNodes();
        }

        for (auto [nodeId, node] : NodeMap_) {
            if (IsChunkOwnerType(node->GetType())) {
                auto* chunkOnwerNode = node->As<TChunkOwnerBase>();
                auto securityTagsUpdateMode = chunkOnwerNode->GetSecurityTagsUpdateMode();

                if (securityTagsUpdateMode == ESecurityTagsUpdateMode::None) {
                    YT_TLOG_ALERT_UNLESS(
                        chunkOnwerNode->DeltaSecurityTags()->IsEmpty(),
                        "Node with a trivial security tags update mode has delta security tags")
                        .With("NodeId", chunkOnwerNode->GetVersionedId())
                        .With("DeltaSecurityTags", chunkOnwerNode->DeltaSecurityTags()->Items)
                        .With("SnapshotSecurityTags", chunkOnwerNode->SnapshotSecurityTags()->Items);
                } else if (securityTagsUpdateMode == ESecurityTagsUpdateMode::Append) {
                    YT_TLOG_ALERT_IF(
                        chunkOnwerNode->DeltaSecurityTags()->IsEmpty(),
                        "Node with append security tags update mode has empty delta security tags")
                        .With("NodeId", chunkOnwerNode->GetVersionedId())
                        .With("DeltaSecurityTags", chunkOnwerNode->DeltaSecurityTags()->Items)
                        .With("SnapshotSecurityTags", chunkOnwerNode->SnapshotSecurityTags()->Items);
                }

                if (chunkOnwerNode->IsTrunk()) {
                    auto updateMode = chunkOnwerNode->GetUpdateMode();
                    YT_TLOG_ALERT_UNLESS(updateMode == NChunkClient::EUpdateMode::None, "Trunk node with non-trivial update mode was found")
                        .With("NodeId", nodeId)
                        .With("UpdateMode", updateMode);

                    YT_TLOG_ALERT_UNLESS(
                        securityTagsUpdateMode == ESecurityTagsUpdateMode::None,
                        "Trunk node with non-trivial security tags update mode was found")
                        .With("NodeId", nodeId)
                        .With("SecurityTagsUpdateMode", securityTagsUpdateMode);
                }
            }

            if (!node->IsTrunk()) {
                auto transactionId = node->GetTransaction()->GetId();
                if (!transactionToBranchedNodes.contains(transactionId)) {
                    YT_TLOG_ALERT("Found a branch without active transaction")
                        .With("NodeId", node->GetVersionedId());
                    continue;
                }

                if (!transactionToBranchedNodes[transactionId].Contains(node)) {
                    YT_TLOG_ALERT("Found a branch missing in the transaction's BranchedNodeSet")
                        .With("NodeId", node->GetVersionedId());
                } else {
                    transactionToBranchedNodes[transactionId].EraseOrCrash(node);
                }

                continue;
            }

            auto expectedRefCounter = GetOrCrash(nodeRefCounters, node);
            auto actualRefCounter = node->GetObjectRefCounter();
            if (expectedRefCounter != actualRefCounter) {
                // Refs for Sequoia nodes are determined based on reachability.
                // However, during PrepareCreateNode, nodes in the BeingCreated state have an additional strong ref,
                // whereas during MaterializeNode they do not.
                // See sequoia_actions_executor for more details.
                if (node->IsSequoia() && node->MutableSequoiaProperties() && node->MutableSequoiaProperties()->BeingCreated) {
                    YT_TLOG_ALERT_UNLESS(expectedRefCounter == actualRefCounter + 1, "Node in BeingCreated state has unexpected ref counter")
                        .With("NodeId", node->GetId())
                        .With("ExpectedRefCounter", expectedRefCounter)
                        .With("ActualRefCounter", actualRefCounter);
                } else {
                    YT_TLOG_ALERT("Node has unexpected ref counter")
                        .With("NodeId", node->GetId())
                        .With("ExpectedRefCounter", expectedRefCounter)
                        .With("ActualRefCounter", actualRefCounter);
                }
            }

            if (node->GetObjectRefCounter() == 0 &&
                node->GetObjectWeakRefCounter() == 0 &&
                node->GetObjectEphemeralRefCounter() == 0 &&
                !garbageCollector->IsRegisteredZombie(node) &&
                !garbageCollector->IsEphemeralGhost(node) &&
                !garbageCollector->IsWeakGhost(node))
            {
                YT_TLOG_ALERT("Node leak detected")
                    .With("NodeId", node->GetId());
            }
        }

        for (auto& [transactionId, branchNodeSet] : transactionToBranchedNodes) {
            for (auto node : branchNodeSet) {
                YT_TLOG_ALERT("Found a branch missing in the entity map, but held by a transaction")
                    .With("NodeId", node->GetVersionedId());
            }
        }
    }

    THashMap<TCypressNode*, int> ComputeNodeRefCounters() const
    {
        const auto& garbageCollector = Bootstrap_->GetObjectManager()->GetGarbageCollector();

        THashMap<TCypressNode*, int> nodeToRefCounter;

        for (auto [nodeId, node] : NodeMap_) {
            if (!node->IsTrunk()) {
                continue;
            }

            auto trunkRefCounter = 0;

            if (garbageCollector->IsRegisteredZombie(node) || garbageCollector->IsEphemeralGhost(node) || garbageCollector->IsWeakGhost(node)) {
                trunkRefCounter = 0;
            } else if (node->IsBuiltin() || node->IsForeign()) {
                trunkRefCounter = 1;
            } else if (node->IsSequoia()) {
                // Scion is also counted here.
                trunkRefCounter = static_cast<int>(node->GetReachable() || (node->MutableSequoiaProperties() && node->MutableSequoiaProperties()->BeingCreated));
            } else if (node->GetType() == EObjectType::PortalExit) {
                trunkRefCounter = static_cast<int>(node->GetReachable());
            }

            EmplaceOrCrash(nodeToRefCounter, node, trunkRefCounter);
        }

        ComputeNodeRefCountersFromBranches(nodeToRefCounter);
        ComputeNodeRefCountersFromTableNodes(nodeToRefCounter);
        ComputeNodeRefCountersFromMapNodes(nodeToRefCounter);
        ComputeNodeRefCountersFromPluginEvents(&nodeToRefCounter);

        return nodeToRefCounter;
    }

    void ComputeNodeRefCountersFromBranches(THashMap<TCypressNode*, int>& nodeToRefCounter) const
    {
        for (auto [nodeId, node] : NodeMap_) {
            if (!node->IsTrunk()) {
                YT_TLOG_ALERT_IF(node->GetObjectRefCounter() > 0, "Found a branch with non-zero RefCounter")
                    .With("NodeId", node->GetVersionedId())
                    .With("RefCounter", node->GetObjectRefCounter());

                auto* trunkNode = node->GetTrunkNode();

                YT_TLOG_ALERT_UNLESS(nodeToRefCounter.contains(trunkNode), "Found a branch without trunk node")
                    .With("Node", node->GetVersionedId());

                ++nodeToRefCounter[trunkNode];
            }
        }
    }

    void ComputeNodeRefCountersFromTableNodes(THashMap<TCypressNode*, int>& nodeToRefCounter) const
    {
        for (auto [nodeId, node] : NodeMap_) {
            if (!IsTableType(node->GetType())) {
                continue;
            }

            auto* tableNode = node->As<TTableNode>();
            if (auto* hunkStorageNode = tableNode->GetHunkStorage()) {
                ++nodeToRefCounter[hunkStorageNode->GetTrunkNode()];
            }
        }
    }

    void ComputeNodeRefCountersFromMapNodes(THashMap<TCypressNode*, int>& nodeToRefCounter) const
    {
        THashSet<const TCypressMapNode::TChildren*> childrenMaps;
        for (auto [nodeId, node] : NodeMap_) {
            if (node->GetNodeType() != ENodeType::Map) {
                continue;
            }

            if (node->IsSequoia()) {
                continue;
            }

            auto* mapNode = node->As<TCypressMapNode>();
            childrenMaps.emplace(mapNode->GetChildren());
        }

        for (const auto* childrenMap : childrenMaps) {
            for (const auto& [child, _] : childrenMap->ChildToKey()) {
                ++nodeToRefCounter[child.Get()];
            }
        }
    }

    void ComputeNodeRefCountersFromPluginEvents(THashMap<TCypressNode*, int>* nodeToRefCounter) const
    {
        for (const auto& [nodeId, refCounter] : Bootstrap_->GetPluginManager()->GetNodeRefCounters()) {
            auto* node = NodeMap_.Get(TVersionedNodeId(nodeId));
            GetOrCrash(*nodeToRefCounter, node) += refCounter;
        }
    }

    void InitBuiltins()
    {
        if (auto* untypedRootNode = FindNode(TVersionedNodeId(RootNodeId_))) {
            // Root node already exists.
            RootNode_ = untypedRootNode->As<TCypressMapNode>();
        } else {
            // Create the root node.
            const auto& securityManager = Bootstrap_->GetSecurityManager();
            auto rootNodeHolder = TPoolAllocator::New<TCypressMapNode>(TVersionedNodeId(RootNodeId_));
            rootNodeHolder->SetTrunkNode(rootNodeHolder.get());
            rootNodeHolder->Account().Assign(securityManager->GetSysAccount());
            rootNodeHolder->Acd().SetInherit(false);
            rootNodeHolder->Acd().AddEntry(TAccessControlEntry(
                ESecurityAction::Allow,
                securityManager->GetEveryoneGroup(),
                EPermission::Read));
            rootNodeHolder->Acd().SetOwner(securityManager->GetRootUser());
            rootNodeHolder->SetReachable(true);

            RootNode_ = rootNodeHolder.get();
            NodeMap_.Insert(TVersionedNodeId(RootNodeId_), std::move(rootNodeHolder));
            YT_VERIFY(RootNode_->RefObject() == 1);
        }

        RootShard_ = FindShard(RootShardId_);
        if (!RootShard_) {
            // Create the root shard.
            auto rootShardHolder = TPoolAllocator::New<TCypressShard>(RootShardId_);
            rootShardHolder->SetRoot(RootNode_);

            RootShard_ = rootShardHolder.get();
            RootShard_->SetName(SuggestCypressShardName(RootShard_));
            ShardMap_.Insert(RootShardId_, std::move(rootShardHolder));

            SetShard(RootNode_, RootShard_);
        }
    }


    void OnRecoveryComplete() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::OnRecoveryComplete();

        AccessTracker_->Start();
    }

    void OnStopLeading() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::OnStopLeading();

        OnStopEpoch();
    }

    void OnStopFollowing() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::OnStopFollowing();
        OnStopEpoch();
    }

    void OnStopEpoch()
    {
        AccessTracker_->Stop();
        ResolveCache_->Clear();
    }


    TCypressNode* RegisterNode(std::unique_ptr<TCypressNode> trunkNodeHolder)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(trunkNodeHolder->IsTrunk());

        auto nodeId = trunkNodeHolder->GetId();
        auto* node = NodeMap_.Insert(TVersionedNodeId(nodeId), std::move(trunkNodeHolder));

        const auto* hydraContext = GetCurrentHydraContext();
        node->SetCreationTime(hydraContext->GetTimestamp());
        node->SetAccessTime(hydraContext->GetTimestamp());

        node->SetModified(EModificationType::Content);
        node->SetModified(EModificationType::Attributes);

        if (node->IsExternal()) {
            YT_TLOG_DEBUG("External node registered")
                .With("NodeId", node->GetId())
                .With("Type", node->GetType())
                .With("ExternalCellTag", node->GetExternalCellTag());
        } else {
            YT_TLOG_DEBUG("Node registered")
                .With("Foreign", node->IsForeign())
                .With("NodeId", node->GetId())
                .With("Type", node->GetType());
        }

        return node;
    }

    void ZombifyNode(TCypressNode* trunkNode)
    {
        const auto& handler = GetHandler(trunkNode);
        handler->Zombify(trunkNode);
    }

    void DestroyNode(TCypressNode* trunkNode)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_ASSERT(trunkNode->IsTrunk());

        const auto& lockingState = trunkNode->LockingState();

        for (auto lock : lockingState.AcquiredLocks) {
            lock->SetTrunkNode(nullptr);
            // NB: Transaction may have more than one lock for a given node.
            lock->GetTransaction()->LockedNodes().erase(trunkNode);
        }

        const auto& objectManager = Bootstrap_->GetObjectManager();
        for (auto lock : lockingState.PendingLocks) {
            YT_TLOG_DEBUG("Lock orphaned due to node removal")
                .With("LockId", lock->GetId())
                .With("NodeId", trunkNode->GetId());
            lock->SetTrunkNode(nullptr);

            auto transaction = lock->GetTransaction();
            transaction->DetachLock(lock, objectManager);
        }

        trunkNode->ResetLockingState();

        Bootstrap_->GetExpirationTracker()->OnNodeDestroyed(trunkNode);

        const auto& handler = GetHandler(trunkNode);
        handler->Destroy(trunkNode);

        // Remove the object from the map but keep it alive.
        Y_UNUSED(NodeMap_.Release(trunkNode->GetVersionedId()).release());
    }

    void RecreateNodeAsGhost(TCypressNode* trunkNode)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_ASSERT(trunkNode->IsTrunk());

        const auto& handler = GetHandler(trunkNode);
        handler->RecreateAsGhost(trunkNode);
    }


    void OnTransactionCommitted(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        YT_VERIFY(transaction->NestedTransactions().empty());

        const auto& prelockTracker = Bootstrap_->GetPrelockTracker();
        auto unlockedNodes = prelockTracker->OnTransactionFinished(transaction);

        MergeBranchedNodes(transaction);
        ReleaseLocks(transaction, transaction->GetParent());

        CheckPendingLocksAfterPrelocksRelease(std::move(unlockedNodes));
    }

    void OnTransactionAborted(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        YT_VERIFY(transaction->NestedTransactions().empty());

        const auto& prelockTracker = Bootstrap_->GetPrelockTracker();
        auto unlockedNodes = prelockTracker->OnTransactionFinished(transaction);

        RemoveBranchedNodes(transaction);
        ReleaseLocks(transaction, false);

        CheckPendingLocksAfterPrelocksRelease(std::move(unlockedNodes));
    }

    void CheckPendingLocksAfterPrelocksRelease(TCompactVector<TNodeId, 8> unlockedNodes)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (!GetDynamicConfig()->CheckPendingLocksAfterPrelockRelease) {
            return;
        }

        SortUnique(unlockedNodes);
        for (auto nodeId : unlockedNodes) {
            if (auto* trunkNode = FindNode(TVersionedNodeId(nodeId))) {
                CheckPendingLocks(trunkNode);
            }
        }
    }

    template <NMpl::CInvocable<void(TCypressNode*)> TDoCheck, NMpl::CInvocable<bool()> TIsCheckFinished>
    struct TCheckSubtreeTrunkNodesTraverser
    {
        TDoCheck DoCheck;
        TIsCheckFinished IsCheckFinished;
    };

    template <typename TTraverser>
    void CheckSubtreeTrunkNodes(
        TCypressNode* trunkNode,
        TTransaction* transaction,
        bool recursive,
        TTraverser& traverser)
    {
        TSubtreeNodes nodes;
        if (recursive) {
            ListSubtreeNodes(trunkNode, transaction, true, [] (TCypressNode*) { return true; }, &nodes);
        } else {
            nodes.push_back(trunkNode);
        }

        Sort(nodes, TCypressNodeIdComparer());

        for (auto* node : nodes) {
            auto* trunkNode = node->GetTrunkNode();
            traverser.DoCheck(trunkNode);
            if (traverser.IsCheckFinished()) {
                break;
            }
        }
    }

    template <typename F>
    void ForEachSubtreeNode(
        TCypressNode* trunkNode,
        TTransaction* transaction,
        bool recursive,
        F processNode)
    {
        TSubtreeNodes nodes;
        if (recursive) {
            ListSubtreeNodes(trunkNode, transaction, true, [] (TCypressNode*) { return true; }, &nodes);

            // For determinism.
            Sort(nodes, TCypressNodeIdComparer());

            for (auto* node : nodes) {
                processNode(node);
            }
        } else {
            processNode(trunkNode);
        }
    }

    struct TCheckLockSuccess
    { };

    struct TCheckLockErrorConflict
    {
        TError Error;
    };

    struct TCheckLockErrorTooManyLocks
    {
        TError Error;
    };

    struct TCheckLockErrorInvalidLockRequest
    {
        TError Error;
    };

    using TCheckLockResult = std::variant<
        TCheckLockSuccess,
        TCheckLockErrorConflict,
        TCheckLockErrorTooManyLocks,
        TCheckLockErrorInvalidLockRequest>;

    TCheckLockResult CheckLock(
        TCypressNode* trunkNode,
        TTransaction* transaction,
        const TLockRequest& request,
        bool recursive,
        bool checkLockCount = true)
    {
        TCheckLockResult error;
        auto doCheck = [&] (TCypressNode* trunkNode) {
            error = DoCheckLock(trunkNode, transaction, request, checkLockCount);
        };
        auto isCheckFinished = [&] {
            return !std::holds_alternative<TCheckLockSuccess>(error);
        };

        TCheckSubtreeTrunkNodesTraverser traverser{
            .DoCheck = doCheck,
            .IsCheckFinished = isCheckFinished,
        };

        // Validate all potential locks to see if we need to take at least one of them.
        // This throws an exception in case the validation fails.
        CheckSubtreeTrunkNodes(trunkNode, transaction, recursive, traverser);

        Visit(error,
            [&] (const TCheckLockSuccess&) { },
            [&] (const auto& error) {
                YT_TLOG_ALERT_IF(error.Error.IsOK(), "Lock check failed but the error inside is empty")
                    .With("ErrorType", TypeName(error));
            });

        return error;
    }

    TCheckLockResult DoCheckLock(TCypressNode* trunkNode, TTransaction* transaction, const TLockRequest& request, bool checkLockCount)
    {
        {
            auto checkResult = DoCheckLockWithoutPrelocks(trunkNode, transaction, request, checkLockCount);
            if (!std::holds_alternative<TCheckLockSuccess>(checkResult)) {
                return checkResult;
            }
        }
        {
            const auto& prelockTracker = Bootstrap_->GetPrelockTracker();
            auto error = prelockTracker->CheckLock(transaction, trunkNode->GetId(), request);
            if (!error.IsOK()) {
                return TCheckLockErrorConflict(std::move(error));
            }
        }
        return TCheckLockSuccess();
    }

    TCheckLockResult DoCheckLockWithoutPrelocks(
        TCypressNode* trunkNode,
        TTransaction* transaction,
        const TLockRequest& request,
        bool checkLockCount)
    {
        YT_ASSERT(trunkNode->IsTrunk());
        YT_VERIFY(transaction || request.Mode != ELockMode::Snapshot);

        if (trunkNode->GetType() == EObjectType::Plugin) {
            if (transaction) {
                return TCheckLockErrorInvalidLockRequest(TError("Plugin nodes do not support transactions"));
            }

            auto* pluginNode = trunkNode->As<TPluginNode>();
            if (pluginNode->GetPluginState() == EPluginState::Broken) {
                return TCheckLockErrorInvalidLockRequest(TError("Plugin node is broken")
                    .With("node_id", pluginNode->GetId())
                    .With("plugin_id", pluginNode->GetPluginId()));
            }

            if (Bootstrap_->GetPluginManager()->IsNodeBeingCloned(trunkNode->GetId())) {
                return TCheckLockErrorInvalidLockRequest(TError("Plugin node is the source of a pending copy or move")
                    .With("node_id", trunkNode->GetId()));
            }

            // Even without a transaction, AddChild takes an exclusive lock on the new plugin,
            // which is already BeingCreated but not yet reachable. Allow that lock so creation
            // can attach the node. Once reachable, reject exclusive locks (e.g. for removal)
            // until the plugin acknowledges creation.
            if (request.Mode == ELockMode::Exclusive &&
                trunkNode->GetReachable() &&
                pluginNode->GetPluginState() == EPluginState::BeingCreated)
            {
                return TCheckLockErrorInvalidLockRequest(TError("Plugin node is being created")
                    .With("node_id", trunkNode->GetId()));
            }
        }

        const auto& objectManager = Bootstrap_->GetObjectManager();
        const auto& handler = objectManager->GetHandler(trunkNode);
        if (Any(handler->GetFlags() & ETypeFlags::ForbidLocking)) {
            THROW_ERROR_EXCEPTION("Cannot lock objects of type %Qlv",
                trunkNode->GetType());
        }

        const auto& lockingState = trunkNode->LockingState();
        const auto& transactionAndKeyToSharedLocks = lockingState.TransactionAndKeyToSharedLocks;
        const auto& keyToSharedLocks = lockingState.KeyToSharedLocks;
        const auto& transactionToExclusiveLocks = lockingState.TransactionToExclusiveLocks;

        // Handle snapshot locks.
        if (transaction && lockingState.HasSnapshotLock(transaction)) {
            if (request.Mode == ELockMode::Snapshot) {
                // Already taken by this transaction.
                return TCheckLockSuccess{};
            } else {
                // Cannot take non-snapshot lock when a snapshot lock is already taken.
                return TCheckLockErrorInvalidLockRequest(TError(
                    NCypressClient::EErrorCode::SameTransactionLockConflict,
                    "Cannot take %Qlv lock for node %v since %Qlv lock is already taken by same transaction %v",
                    request.Mode,
                    GetNodePath(trunkNode, transaction),
                    ELockMode::Snapshot,
                    transaction->GetId()));
            }
        }

        // New snapshot lock.
        if (request.Mode == ELockMode::Snapshot) {
            if (transaction) {
                // Check if a non-snapshot lock is already taken by this transaction.
                if (lockingState.HasExclusiveLock(transaction)) {
                    return TCheckLockErrorInvalidLockRequest(TError(
                        NCypressClient::EErrorCode::SameTransactionLockConflict,
                        "Cannot take %Qlv lock for node %v since %Qlv lock is already taken by same transaction %v",
                        request.Mode,
                        GetNodePath(trunkNode, transaction),
                        ELockMode::Exclusive,
                        transaction->GetId()));
                }
                if (lockingState.HasSharedLock(transaction)) {
                    return TCheckLockErrorInvalidLockRequest(TError(
                        NCypressClient::EErrorCode::SameTransactionLockConflict,
                        "Cannot take %Qlv lock for node %v since %Qlv lock is already taken by same transaction %v",
                        request.Mode,
                        GetNodePath(trunkNode, transaction),
                        ELockMode::Shared,
                        transaction->GetId()));
                }

                // Check if any nested transaction has taken a non-snapshot lock.
                auto lockModeBelow = GetStrongestLockModeOfNestedTransactions(trunkNode, transaction);
                if (lockModeBelow > ELockMode::Snapshot) {
                    return TCheckLockErrorInvalidLockRequest(TError(
                        NCypressClient::EErrorCode::DescendantTransactionLockConflict,
                        "Cannot take %Qlv lock for node %v since %Qlv lock is already taken by a descendant transaction",
                        request.Mode,
                        GetNodePath(trunkNode, transaction),
                        lockModeBelow));
                }
            }

            return TCheckLockSuccess();
        }

        if (transaction) {
            // Check if any of parent transactions has taken a snapshot lock.
            auto currentTransaction = transaction->GetParent();
            while (currentTransaction) {
                if (lockingState.HasSnapshotLock(currentTransaction)) {
                    return TCheckLockErrorInvalidLockRequest(TError(
                        NCypressClient::EErrorCode::SameTransactionLockConflict,
                        "Cannot take %Qlv lock for node %v since %Qlv lock is already taken by parent transaction %v",
                        request.Mode,
                        GetNodePath(trunkNode, transaction),
                        ELockMode::Snapshot,
                        currentTransaction->GetId()));
                }
                currentTransaction = currentTransaction->GetParent();
            }

            if (checkLockCount && trunkNode->IsNative()) {
                // Validate lock count.
                const auto& config = GetDynamicConfig();
                auto lockCountLimit = config->MaxLocksPerTransactionSubtree;
                currentTransaction = transaction;
                while (currentTransaction) {
                    auto recursiveLockCount = currentTransaction->GetRecursiveLockCount();
                    if (recursiveLockCount >= lockCountLimit) {
                        return TCheckLockErrorTooManyLocks(TError(
                            NCypressClient::EErrorCode::TooManyLocksOnTransaction,
                            "Cannot create %Qlv lock for node %v since transaction %v and its descendants already have %v locks associated with them",
                            request.Mode,
                            GetNodePath(trunkNode, transaction),
                            currentTransaction->GetId(),
                            recursiveLockCount));
                    }
                    currentTransaction = currentTransaction->GetParent();
                }
            }
        }

        auto enableMoreEfficientConflictCheck = GetDynamicConfig()->EnableMoreEfficientConflictCheck;
        auto checkExistingLock = [&] (const TLock* existingLock) {
            auto existingTransaction = existingLock->GetTransaction();
            if (enableMoreEfficientConflictCheck &&
                transaction == existingTransaction &&
                request.Mode <= existingLock->Request().Mode)
            {
                // A stronger (or equal) lock is taken under the same transaction. No need to check the rest.
                return ELockCheckResult::OK;
            }

            if (!IsConcurrentTransaction(transaction, existingTransaction)) {
                return ELockCheckResult::Inconclusive;
            }

            return ELockCheckResult::Conflict;
        };

        auto buildConflictErrorMessage = [&] (const TLock* existingLock) {
            auto existingTransaction = existingLock->GetTransaction();
            switch (request.Key.Kind) {
                case ELockKeyKind::None:
                    return TCheckLockErrorConflict(TError(
                        NCypressClient::EErrorCode::ConcurrentTransactionLockConflict,
                        "Cannot take %Qlv lock for node %v since %Qlv lock is taken by concurrent transaction %v",
                        request.Mode,
                        GetNodePath(trunkNode, transaction),
                        existingLock->Request().Mode,
                        existingTransaction->GetId())
                        .With("winner_transaction", existingTransaction->GetErrorDescription()));

                case ELockKeyKind::Child:
                    return TCheckLockErrorConflict(TError(
                        NCypressClient::EErrorCode::ConcurrentTransactionLockConflict,
                        "Cannot take lock for child %Qv of node %v since this child is locked by concurrent transaction %v",
                        request.Key.Name,
                        GetNodePath(trunkNode, transaction),
                        existingTransaction->GetId())
                        .With("winner_transaction", existingTransaction->GetErrorDescription()));

                case ELockKeyKind::Attribute:
                    return TCheckLockErrorConflict(TError(
                        NCypressClient::EErrorCode::ConcurrentTransactionLockConflict,
                        "Cannot take lock for attribute %Qv of node %v since this attribute is locked by concurrent transaction %v",
                        request.Key.Name,
                        GetNodePath(trunkNode, transaction),
                        existingTransaction->GetId())
                        .With("winner_transaction", existingTransaction->GetErrorDescription()));

                default:
                    YT_ABORT();
            }
        };

        auto enableEvenMoreEfficientConflictCheck = GetDynamicConfig()->EnableEvenMoreEfficientConflictCheck;
        auto it = transactionToExclusiveLocks.begin();
        while (it != transactionToExclusiveLocks.end()) {
            auto checkResult = checkExistingLock(it->second);
            if (checkResult == ELockCheckResult::OK) {
                break;
            } else if (checkResult == ELockCheckResult::Conflict) {
                return buildConflictErrorMessage(it->second);
            }

            if (enableEvenMoreEfficientConflictCheck) {
                it = transactionToExclusiveLocks.upper_bound(it->first);
            } else {
                ++it;
            }
        }

        switch (request.Mode) {
            case ELockMode::Exclusive: {
                auto it = transactionAndKeyToSharedLocks.begin();
                while (it != transactionAndKeyToSharedLocks.end()) {
                    auto checkResult = checkExistingLock(std::get<TLockRawPtr>(*it));
                    if (checkResult == ELockCheckResult::OK) {
                        break;
                    } else if (checkResult == ELockCheckResult::Conflict) {
                        return buildConflictErrorMessage(std::get<TLockRawPtr>(*it));
                    }

                    if (enableEvenMoreEfficientConflictCheck) {
                        it = transactionAndKeyToSharedLocks.upper_bound(std::get<TTransactionRawPtr>(*it));
                    } else {
                        ++it;
                    }
                }
                break;
            }

            case ELockMode::Shared: {
                if (request.Key.Kind != ELockKeyKind::None) {
                    auto range = keyToSharedLocks.equal_range(request.Key);
                    for (auto it = range.first; it != range.second; ++it) {
                        auto checkResult = checkExistingLock(it->second);
                        if (checkResult == ELockCheckResult::OK) {
                            break;
                        } else if (checkResult == ELockCheckResult::Conflict) {
                            return buildConflictErrorMessage(it->second);
                        }
                    }
                }
                break;
            }

            default:
                YT_ABORT();
        }

        return TCheckLockSuccess();
    }

    TError CheckUnlock(
        TCypressNode* trunkNode,
        TTransaction* transaction,
        bool recursive,
        bool explicitOnly)
    {
        TError error;
        auto doCheck = [&] (TCypressNode* trunkNode) {
            error = DoCheckUnlock(trunkNode, transaction, explicitOnly);
        };
        auto isCheckFinished = [&] () {
            return !error.IsOK();
        };

        TCheckSubtreeTrunkNodesTraverser traverser{
            .DoCheck = doCheck,
            .IsCheckFinished = isCheckFinished,
        };

        // Check that unlocking nodes won't drop any data.
        CheckSubtreeTrunkNodes(trunkNode, transaction, recursive, traverser);

        return error;
    }

    TError DoCheckUnlock(
        TCypressNode* trunkNode,
        TTransaction* transaction,
        bool explicitOnly)
    {
        YT_ASSERT(trunkNode->IsTrunk());
        YT_VERIFY(transaction);

        const auto& cypressManager = Bootstrap_->GetCypressManager();

        if (IsUnlockRedundant(trunkNode, transaction, explicitOnly)) {
            return TError();
        }

        auto* branchedNode = cypressManager->FindNode(trunkNode, transaction);
        if (!branchedNode) {
            // Pending locks don't imply branched yet should still be unlockable.
            return TError();
        }

        if (branchedNode->GetLockMode() == ELockMode::Snapshot) {
            return TError();
        }

        auto* originatorNode = branchedNode->GetOriginator();
        const auto& handler = cypressManager->GetHandler(trunkNode);
        if (handler->HasBranchedChanges(originatorNode, branchedNode)) {
            return TError("Node #%v is modified by transaction %Qv and cannot be unlocked",
                branchedNode->GetId(),
                transaction->GetId());
        }

        return TError();
    }

    static bool IsLockRedundant(
        TCypressNode* trunkNode,
        TTransaction* transaction,
        const TLockRequest& request,
        const TLock* lockToIgnore = nullptr)
    {
        YT_ASSERT(trunkNode->IsTrunk());
        YT_ASSERT(request.Mode != ELockMode::None);

        if (!transaction) {
            return true;
        }

        const auto& lockingState = trunkNode->LockingState();
        switch (request.Mode) {
            case ELockMode::Exclusive: {
                auto range = lockingState.TransactionToExclusiveLocks.equal_range(transaction);
                for (auto it = range.first; it != range.second; ++it) {
                    auto existingLock = it->second;
                    if (existingLock != lockToIgnore &&
                        existingLock->Request().Key == request.Key)
                    {
                        return true;
                    }
                }
                break;
            }

            case ELockMode::Shared: {
                auto range = lockingState.TransactionAndKeyToSharedLocks.equal_range(std::pair(transaction, request.Key));
                for (auto it = range.first; it != range.second; ++it) {
                    auto existingLock = get<TLockRawPtr>(*it);
                    if (existingLock != lockToIgnore) {
                        return true;
                    }
                }
                break;
            }

            case ELockMode::Snapshot: {
                auto range = lockingState.TransactionToSnapshotLocks.equal_range(transaction);
                for (auto it = range.first; it != range.second; ++it) {
                    const auto* existingLock = it->second;
                    if (existingLock != lockToIgnore) {
                        return true;
                    }
                }
                break;
            }

            default:
                YT_ABORT();
        }

        return false;
    }

    bool IsUnlockRedundant(
        TCypressNode* trunkNode,
        TTransaction* transaction,
        bool explicitOnly)
    {
        YT_ASSERT(transaction);

        auto isLockRelevant = [&] (TLock* lock) {
            return (lock->GetTransaction() == transaction) && (!explicitOnly || !lock->GetImplicit());
        };

        const auto& lockingState = trunkNode->LockingState();
        const auto& pendingLocks = lockingState.PendingLocks;
        if (std::find_if(pendingLocks.begin(), pendingLocks.end(), isLockRelevant) != pendingLocks.end()) {
            return false;
        }
        const auto& acquiredLocks = lockingState.AcquiredLocks;
        if (std::find_if(acquiredLocks.begin(), acquiredLocks.end(), isLockRelevant) != acquiredLocks.end()) {
            return false;
        }

        return true;
    }

    static bool IsAncestorTransaction(
        TTransaction* transaction,
        TTransaction* parent)
    {
        auto* currentTransaction = transaction;
        while (currentTransaction) {
            if (currentTransaction == parent) {
                return true;
            }
            currentTransaction = currentTransaction->GetParent();
        }
        return false;
    }

    static bool IsConcurrentTransaction(
        TTransaction* requestingTransaction,
        TTransaction* existingTransaction)
    {
        return
            !requestingTransaction ||
            !IsAncestorTransaction(requestingTransaction, existingTransaction);
    }

    TCypressNode* DoAcquireLock(
        TLock* lock,
        bool dontLockForeign = false)
    {
        auto trunkNode = lock->GetTrunkNode();
        auto transaction = lock->GetTransaction();
        const auto& request = lock->Request();

        YT_TLOG_DEBUG("Lock acquired")
            .With("LockId", lock->GetId());

        YT_VERIFY(lock->GetState() == ELockState::Pending);
        lock->SetState(ELockState::Acquired);

        const auto* hydraContext = GetCurrentHydraContext();
        lock->SetAcquisitionTime(hydraContext->GetTimestamp());

        auto* lockingState = trunkNode->MutableLockingState();
        lockingState->PendingLocks.erase(lock->GetLockListIterator());
        lockingState->AcquiredLocks.push_back(lock);
        lock->SetLockListIterator(--lockingState->AcquiredLocks.end());

        RegisterLock(lock);

        if (transaction->LockedNodes().insert(trunkNode).second) {
            YT_TLOG_DEBUG("Node locked")
                .With("NodeId", trunkNode->GetId())
                .With("TransactionId", transaction->GetId())
                .With("DontLockForeign", dontLockForeign);
        }

        if (trunkNode->IsExternal() && !dontLockForeign) {
            PostLockForeignNodeRequest(lock);
        }

        // Branch node, if needed.
        auto* branchedNode = FindNode(trunkNode, transaction);
        if (branchedNode) {
            if (branchedNode->GetLockMode() < request.Mode) {
                branchedNode->SetLockMode(request.Mode);
            }
            return branchedNode;
        }

        TCypressNode* originatingNode;
        std::vector<TTransaction*> intermediateTransactions;
        // Walk up to the root, find originatingNode, construct the list of
        // intermediate transactions.
        auto currentTransaction = transaction;
        while (true) {
            originatingNode = FindNode(trunkNode, currentTransaction);
            if (originatingNode) {
                break;
            }
            if (!currentTransaction) {
                break;
            }
            intermediateTransactions.push_back(currentTransaction);
            currentTransaction = currentTransaction->GetParent();
        }

        YT_VERIFY(originatingNode);
        YT_VERIFY(!intermediateTransactions.empty());

        if (request.Mode == ELockMode::Snapshot) {
            // Branch at requested transaction only.
            return BranchNode(originatingNode, transaction, request);
        } else {
            // Branch at all intermediate transactions.
            std::reverse(intermediateTransactions.begin(), intermediateTransactions.end());
            auto* currentNode = originatingNode;
            for (auto* transactionToBranch : intermediateTransactions) {
                currentNode = BranchNode(currentNode, transactionToBranch, request);
            }
            return currentNode;
        }
    }

    static void RegisterLock(TLock* lock)
    {
        auto transaction = lock->GetTransaction();
        auto* lockingState = lock->GetTrunkNode()->MutableLockingState();

        switch (lock->Request().Mode) {
            case ELockMode::Snapshot:
                if (auto [it, inserted] = lockingState->TransactionToSnapshotLocks.emplace(transaction, lock);
                    inserted)
                {
                    lock->SetTransactionToSnapshotLocksIterator(it);
                } else {
                    AlertDuplicateLock(lock);
                }
                break;

            case ELockMode::Shared:
                if (auto [it, inserted] = lockingState->TransactionAndKeyToSharedLocks.emplace(transaction, lock->Request().Key, lock);
                    inserted)
                {
                    lock->SetTransactionAndKeyToSharedLocksIterator(it);
                    if (lock->Request().Key.Kind != ELockKeyKind::None) {
                        auto [it, inserted] = lockingState->KeyToSharedLocks.emplace(lock->Request().Key, lock);
                        if (inserted) {
                            lock->SetKeyToSharedLocksIterator(it);
                        } else {
                            YT_TLOG_ALERT("Duplicate shared lock entry detected")
                                .With("LockId", lock->GetId());
                        }
                    }
                } else {
                    AlertDuplicateLock(lock);
                }
                break;

            case ELockMode::Exclusive:
                if (auto [it, inserted] = lockingState->TransactionToExclusiveLocks.emplace(transaction, lock);
                    inserted)
                {
                    lock->SetTransactionToExclusiveLocksIterator(it);
                } else {
                    AlertDuplicateLock(lock);
                }
                break;

            default:
                YT_ABORT();
        }
    }

    static void AlertDuplicateLock(TLock* lock)
    {
        YT_TLOG_ALERT("Duplicate lock detected")
            .With("NodeId", lock->GetTrunkNode()->GetId())
            .With("TransactionId", lock->GetTransaction()->GetId())
            .With("LockId", lock->GetId())
            .With("LockMode", lock->Request().Mode)
            .With("LockKey", lock->Request().Key);
    }

    TLock* DoCreateLock(
        TCypressNode* trunkNode,
        TTransaction* transaction,
        const TLockRequest& request,
        bool implicit,
        TLockId lockIdHint = {})
    {
        YT_VERIFY(transaction);

        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto id = objectManager->GenerateId(EObjectType::Lock, lockIdHint);
        auto lockHolder = TPoolAllocator::New<TLock>(id);
        auto* lock = LockMap_.Insert(id, std::move(lockHolder));

        lock->SetImplicit(implicit);
        lock->SetState(ELockState::Pending);
        lock->SetTrunkNode(trunkNode);
        lock->Request() = request;

        const auto* hydraContext = GetCurrentHydraContext();
        lock->SetCreationTime(hydraContext->GetTimestamp());

        auto* lockingState = trunkNode->MutableLockingState();
        lockingState->PendingLocks.push_back(lock);
        lock->SetLockListIterator(--lockingState->PendingLocks.end());

        transaction->AttachLock(lock, objectManager);

        YT_TLOG_DEBUG("Lock created")
            .With("LockId", id)
            .With("Mode", request.Mode)
            .With("Key", request.Key)
            .With("NodeId", TVersionedNodeId(trunkNode->GetId(), transaction->GetId()))
            .With("Implicit", implicit)
            .With("TransactionRecursiveLockCount", transaction->GetRecursiveLockCount() + 1);

        return lock;
    }

    // NB: That this function does _not_ remove nodes from
    // #transaction->LockedNodes(). It's a caller responsibility since almost
    // always this function is caled on transaction finish and it's cheaper to
    // clear whole map |LockedNodes()| at once then removing every given locked
    // node from it.
    void DoReleaseLocks(
        TTransaction* transaction,
        bool promote,
        TRange<TLock*> locks,
        TRange<TCypressNode*> lockedNodes)
    {
        auto parentTransaction = transaction->GetParent();

        for (auto* lock : locks) {
            auto trunkNode = lock->GetTrunkNode();
            // Decide if the lock must be promoted.
            if (promote &&
                lock->Request().Mode != ELockMode::Snapshot &&
                (!lock->GetImplicit() || !IsLockRedundant(trunkNode, parentTransaction, lock->Request(), lock)))
            {
                DoPromoteLock(lock);
            } else {
                DoRemoveLock(lock, /*resetEmptyLockingState*/ true);
            }
        }

        for (auto* trunkNode : lockedNodes) {
            YT_TLOG_DEBUG("Node unlocked")
                .With("NodeId", trunkNode->GetId())
                .With("TransactionId", transaction->GetId());
        }

        for (auto* trunkNode : lockedNodes) {
            CheckPendingLocks(trunkNode);
        }

        for (auto* trunkNode : lockedNodes) {
            if (trunkNode->TryGetExpirationTimeoutProperties() &&
                !trunkNode->GetTouchTime() &&
                trunkNode->IsNative()) // COMPAT(shakurov): remove this part.
            {
                YT_TLOG_ALERT("Touching a node with an expiration timeout but without a touch time")
                    .With("NodeId", trunkNode->GetId());
                auto* context = GetCurrentHydraContext();
                trunkNode->SetTouchTime(context->GetTimestamp());
            }
            Bootstrap_->GetExpirationTracker()->OnNodeTouched(trunkNode);
        }
    }

    void ReleaseLocks(TTransaction* transaction, bool promote)
    {
        TCompactVector<TLock*, 16> locks(transaction->Locks().begin(), transaction->Locks().end());
        Sort(locks, TObjectIdComparer());

        TCompactVector<TCypressNode*, 16> lockedNodes(transaction->LockedNodes().begin(), transaction->LockedNodes().end());
        transaction->LockedNodes().clear();
        Sort(lockedNodes, TCypressNodeIdComparer());

        DoReleaseLocks(transaction, promote, locks, lockedNodes);
    }

    void ForceRemoveAllLocksForNode(TTransaction* transaction, TCypressNode* trunkNode)
    {
        YT_ASSERT(trunkNode->IsTrunk());

        TCompactVector<TCypressNode*, 1> lockedNodes{trunkNode};
        TCompactVector<TLock*, 16> locks;

        const auto& lockingState = trunkNode->LockingState();

        auto exclusiveLockRange = lockingState.TransactionToExclusiveLocks.equal_range(transaction);
        for (auto it = exclusiveLockRange.first; it != exclusiveLockRange.second; ++it) {
            locks.push_back(it->second);
        }

        auto sharedLockRange = lockingState.TransactionAndKeyToSharedLocks.equal_range(transaction);
        for (auto it = sharedLockRange.first; it != sharedLockRange.second; ++it) {
            auto existingLock = get<TLockRawPtr>(*it);
            locks.push_back(existingLock);
        }

        auto snapshotLockRange = lockingState.TransactionToSnapshotLocks.equal_range(transaction);
        for (auto it = snapshotLockRange.first; it != snapshotLockRange.second; ++it) {
            locks.push_back(it->second);
        }

        // There's no transaction-to-pending lock map so let's hope linear search is ok because there aren't too many pending locks.
        for (auto lock : lockingState.PendingLocks) {
            if (lock->GetTransaction() == transaction) {
                locks.push_back(lock);
            }
        }

        transaction->LockedNodes().erase(trunkNode);
        DoReleaseLocks(transaction, /*promote*/ false, locks, lockedNodes);
    }

    void DoPromoteLock(TLock* lock)
    {
        auto transaction = lock->GetTransaction();
        auto parentTransaction = transaction->GetParent();
        YT_VERIFY(parentTransaction);
        auto trunkNode = lock->GetTrunkNode();

        const auto& objectManager = Bootstrap_->GetObjectManager();
        parentTransaction->AttachLock(lock, objectManager);
        transaction->DetachLock(lock, objectManager, /*resetLockTransaction*/ false);

        if (trunkNode && lock->GetState() == ELockState::Acquired) {
            auto* lockingState = trunkNode->MutableLockingState();
            switch (lock->Request().Mode) {
                case ELockMode::Exclusive:
                    lockingState->TransactionToExclusiveLocks.erase(lock->GetTransactionToExclusiveLocksIterator());
                    if (auto [it, inserted] = lockingState->TransactionToExclusiveLocks.emplace(parentTransaction, lock);
                        inserted)
                    {
                        lock->SetTransactionToExclusiveLocksIterator(it);
                    } else {
                        AlertDuplicateLock(lock);
                    }
                    break;

                case ELockMode::Shared:
                    lockingState->TransactionAndKeyToSharedLocks.erase(lock->GetTransactionAndKeyToSharedLocksIterator());
                    if (auto [it, inserted] = lockingState->TransactionAndKeyToSharedLocks.emplace(parentTransaction, lock->Request().Key, lock);
                        inserted)
                    {
                        lock->SetTransactionAndKeyToSharedLocksIterator(it);
                    } else {
                        AlertDuplicateLock(lock);
                    }
                    break;

                default:
                    YT_ABORT();
            }

            // NB: Node could be locked more than once.
            parentTransaction->LockedNodes().insert(trunkNode);
        }
        YT_TLOG_DEBUG("Lock promoted")
            .With("LockId", lock->GetId())
            .WithFormat("TransactionId", "%v -> %v", transaction->GetId(), parentTransaction->GetId());
    }

    void DoRemoveLock(TLock* lock, bool resetEmptyLockingState)
    {
        auto transaction = lock->GetTransaction();
        auto trunkNode = lock->GetTrunkNode();
        if (trunkNode) {
            auto* lockingState = trunkNode->MutableLockingState();
            switch (lock->GetState()) {
                case ELockState::Acquired: {
                    lockingState->AcquiredLocks.erase(lock->GetLockListIterator());
                    const auto& request = lock->Request();
                    switch (request.Mode) {
                        case ELockMode::Exclusive:
                            lockingState->TransactionToExclusiveLocks.erase(lock->GetTransactionToExclusiveLocksIterator());
                            break;

                        case ELockMode::Shared:
                            lockingState->TransactionAndKeyToSharedLocks.erase(lock->GetTransactionAndKeyToSharedLocksIterator());
                            if (lock->Request().Key.Kind != ELockKeyKind::None) {
                                lockingState->KeyToSharedLocks.erase(lock->GetKeyToSharedLocksIterator());
                            }
                            break;

                        case ELockMode::Snapshot:
                            lockingState->TransactionToSnapshotLocks.erase(lock->GetTransactionToSnapshotLocksIterator());
                            break;

                        default:
                            YT_ABORT();
                    }
                    break;
                }

                case ELockState::Pending:
                    lockingState->PendingLocks.erase(lock->GetLockListIterator());
                    break;

                default:
                    YT_ABORT();
            }

            if (resetEmptyLockingState) {
                trunkNode->ResetLockingStateIfEmpty();
            }
            lock->SetTrunkNode(nullptr);
        }
        const auto& objectManager = Bootstrap_->GetObjectManager();
        transaction->DetachLock(lock, objectManager);

        YT_TLOG_DEBUG("Lock released")
            .With("LockId", lock->GetId())
            .With("TransactionId", transaction->GetId());
    }

    void CheckPendingLocks(TCypressNode* trunkNode)
    {
        // NB: IsOrphaned below relies on object ref-counters. This flush is essential to detect
        // when trunkNode becomes orphaned.
        FlushObjectUnrefs();

        // Since every Sequoia node is orphaned in some sense we have to rely on
        // ref count to check if this node was just removed.
        if (trunkNode->IsSequoia() && !IsObjectAlive(trunkNode)) {
            return;
        }

        // Ignore orphaned nodes. Eventually the node will get destroyed and the lock will become
        // orphaned.
        if (IsOrphaned(trunkNode)) {
            return;
        }

        // Make as many acquisitions as possible.
        const auto& lockingState = trunkNode->LockingState();
        auto it = lockingState.PendingLocks.begin();
        // Be prepared for locking state to vanish.
        while (trunkNode->HasLockingState() && it != lockingState.PendingLocks.end()) {
            // Be prepared to possible iterator invalidation.
            auto lock = *it++;
            auto checkResult = CheckLock(
                trunkNode,
                lock->GetTransaction(),
                lock->Request(),
                /*recursive*/ false,
                /*checkLockCount*/ false);
            if (std::holds_alternative<TCheckLockSuccess>(checkResult)) {
                DoAcquireLock(lock);
            }
        }
    }

    void PostLockForeignNodeRequest(const TLock* lock)
    {
        auto trunkNode = lock->GetTrunkNode();
        auto externalCellTag = trunkNode->GetExternalCellTag();

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        auto externalizedTransactionId = transactionManager->ExternalizeTransaction(lock->GetTransaction(), {externalCellTag});

        NProto::TReqLockForeignNode request;
        ToProto(request.mutable_transaction_id(), externalizedTransactionId);
        ToProto(request.mutable_node_id(), trunkNode->GetId());
        request.set_mode(ToProto(lock->Request().Mode));
        switch (lock->Request().Key.Kind) {
            case ELockKeyKind::None:
                break;
            case ELockKeyKind::Child:
                request.set_child_key(ToProto(lock->Request().Key.Name));
                break;
            case ELockKeyKind::Attribute:
                request.set_attribute_key(ToProto(lock->Request().Key.Name));
                break;
            default:
                break;
        }
        request.set_timestamp(ToProto(lock->Request().Timestamp));

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        multicellManager->PostToMaster(request, externalCellTag);
    }

    void PostUnlockForeignNodeRequest(TCypressNode* trunkNode, TTransaction* transaction, bool explicitOnly)
    {
        auto externalCellTag = trunkNode->GetExternalCellTag();

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        auto externalizedTransactionId = transactionManager->ExternalizeTransaction(transaction, {externalCellTag});

        NProto::TReqUnlockForeignNode request;
        ToProto(request.mutable_transaction_id(), externalizedTransactionId);
        ToProto(request.mutable_node_id(), trunkNode->GetId());
        request.set_explicit_only(explicitOnly);

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        multicellManager->PostToMaster(request, externalCellTag);
    }

    void PostDestroyForeignNodeBeingCreatedRequest(TCypressNode* trunkNode, TTransaction* transaction)
    {
        auto externalCellTag = trunkNode->GetExternalCellTag();

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        auto externalizedTransactionId = transactionManager->ExternalizeTransaction(transaction, {externalCellTag});

        NProto::TReqDestroyForeignNodeBeingCreated request;
        ToProto(request.mutable_transaction_id(), externalizedTransactionId);
        ToProto(request.mutable_node_id(), trunkNode->GetId());

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        multicellManager->PostToMaster(request, externalCellTag);
    }

    template <NMpl::CInvocable<bool(TCypressNode*)> TFilter>
    void ListSubtreeNodes(
        TCypressNode* trunkNode,
        TTransaction* transaction,
        bool includeRoot,
        TFilter&& filter,
        TSubtreeNodes* subtreeNodes)
    {
        YT_ASSERT(trunkNode->IsTrunk());

        if (includeRoot && filter(trunkNode)) {
            subtreeNodes->push_back(trunkNode);
        }

        if (trunkNode->GetNodeType() == ENodeType::Map) {
            auto originators = GetNodeReverseOriginators(transaction, trunkNode);
            TKeyToCypressNode children;
            for (const auto* node : originators) {
                const auto* mapNode = node->As<TCypressMapNode>();
                for (const auto& [key, child] : mapNode->KeyToChild()) {
                    if (child) {
                        children[key] = child;
                    } else {
                        // NB: Erase may fail.
                        children.erase(key);
                    }
                }
            }

            for (const auto& [key, child] : children) {
                ListSubtreeNodes(child, transaction, true, filter, subtreeNodes);
            }
        }
    }

    TCypressNode* BranchNode(
        TCypressNode* originatingNode,
        TTransaction* transaction,
        const TLockRequest& request)
    {
        YT_VERIFY(originatingNode);
        YT_VERIFY(transaction);
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto id = originatingNode->GetId();

        // Create a branched node and initialize its state.
        const auto& handler = GetHandler(originatingNode);
        auto branchedNodeHolder = handler->Branch(originatingNode, transaction, request);

        TVersionedNodeId versionedId(id, transaction->GetId());
        auto* branchedNode = NodeMap_.Insert(versionedId, std::move(branchedNodeHolder));

        YT_VERIFY(branchedNode->GetLockMode() == request.Mode);

        SetGroundUpdateQueueManagerSequenceNumberFromNode(branchedNode, originatingNode);

        // Register the branched node with the transaction.
        transaction->BranchedNodes().InsertOrCrash(branchedNode);

        // The branched node holds an implicit reference to its trunk.
        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->RefObject(originatingNode->GetTrunkNode());

        return branchedNode;
    }

    // Returns originating node (and |nullptr| for snapshot branches).
    // NB: This function does not modify `transaction->BranchedNodes()`.
    TCypressNode* DoMergeNode(
        TTransaction* transaction,
        TCypressNode* branchedNode)
    {
        YT_ASSERT(branchedNode->GetTransaction() == transaction);

        const auto& objectManager = Bootstrap_->GetObjectManager();

        const auto& handler = GetHandler(branchedNode);

        auto* trunkNode = branchedNode->GetTrunkNode();
        auto branchedNodeId = branchedNode->GetVersionedId();
        bool isSnapshotBranch = branchedNode->GetLockMode() == ELockMode::Snapshot;

        TCypressNode* originatingNode = nullptr;

        bool branchedNodeReachable = branchedNode->GetReachable();
        MaybeSetUnreachable(handler, branchedNode);

        if (!isSnapshotBranch) {
            // Merge changes back.
            originatingNode = branchedNode->GetOriginator();
            handler->Merge(originatingNode, branchedNode);

            // The root needs a special handling.
            // When Cypress gets cleared, the root is created and is assigned zero creation time.
            // (We don't have any mutation context at hand to provide a synchronized timestamp.)
            // Later on, Cypress is initialized and filled with nodes.
            // At this point we set the root's creation time.
            if (trunkNode == RootNode_ && !transaction->GetParent() && trunkNode->GetCreationTime() == TInstant::Zero()) {
                originatingNode->SetCreationTime(originatingNode->GetModificationTime());
            }

            SetGroundUpdateQueueManagerSequenceNumberFromNode(originatingNode, branchedNode);
        } else {
            // Destroy the branched copy.
            handler->Zombify(branchedNode);
            handler->Destroy(branchedNode);

            YT_TLOG_DEBUG("Node snapshot destroyed")
                .With("NodeId", branchedNodeId);
        }

        if (originatingNode &&
            originatingNode->IsSequoia() &&
            originatingNode->IsNative())
        {
            // NB: if Sequoia transaction was aborted node stucks in unreachable
            // and "being created" state.
            if (branchedNode->MutableSequoiaProperties()->Tombstone ||
                branchedNode->MutableSequoiaProperties()->BeingCreated)
            {
                originatingNode->MutableSequoiaProperties()->Tombstone = true;

                if (originatingNode->GetReachable()) {
                    handler->SetUnreachable(originatingNode);
                }
                originatingNode = nullptr;
            } else if (!originatingNode->GetReachable()) {
                YT_VERIFY(branchedNodeReachable);
                handler->SetReachable(originatingNode);
            }
        }

        // Drop the implicit reference to the trunk.
        objectManager->UnrefObject(trunkNode);

        // Remove the branched copy.
        NodeMap_.Remove(branchedNodeId);

        YT_TLOG_DEBUG("Branched node removed")
            .With("NodeId", branchedNodeId);

        return originatingNode;
    }

    //! Returns originating node.
    TCypressNode* MergeParticularBranchedNode(TTransaction* transaction, TCypressNode* node)
    {
        transaction->BranchedNodes().EraseOrCrash(node);

        return DoMergeNode(transaction, node);
    }

    void MergeBranchedNodes(TTransaction* transaction)
    {
        for (auto node : transaction->BranchedNodes()) {
            DoMergeNode(transaction, node);
        }
        transaction->BranchedNodes().Clear();
    }

    //! Unbranches all nodes branched by #transaction and updates their version trees.
    void RemoveBranchedNodes(TTransaction* transaction)
    {
        if (transaction->BranchedNodes().Size() != std::ssize(transaction->LockedNodes())) {
            YT_TLOG_ALERT("Transaction branched node count differs from its locked node count")
                .With("TransactionId", transaction->GetId())
                .With("BranchedNodeCount", transaction->BranchedNodes().Size())
                .With("LockedNodeCount", transaction->LockedNodes().size());
        }

        auto& branchedNodes = transaction->BranchedNodes();
        while (!branchedNodes.Empty()) {
            auto* branchedNode = branchedNodes.GetAnyNode();
            RemoveOrUpdateNodesOnLockModeChange(
                branchedNode->GetTrunkNode(),
                transaction,
                branchedNode->GetLockMode(),
                ELockMode::None);
        }
    }

    TCypressNode* DoCloneNode(
        TCypressNode* sourceNode,
        ICypressNodeFactory* factory,
        TNodeId hintId,
        ENodeCloneMode mode,
        IAttributeDictionary* inheritedAttributes)
    {
        // Prepare account.
        auto* account = factory->GetClonedNodeAccount(sourceNode->Account().Get());

        const auto& handler = GetHandler(sourceNode);
        auto* clonedTrunkNode = handler->Clone(
            sourceNode,
            inheritedAttributes,
            factory,
            hintId,
            mode,
            account);

        auto* sourceTrunkNode = sourceNode->GetTrunkNode();

        // Set owner.
        {
            const auto& securityManager = Bootstrap_->GetSecurityManager();
            auto clonedAcd = securityManager->GetAcd(clonedTrunkNode).AsMutable();
            if (factory->ShouldPreserveOwner()) {
                auto sourceAcd = securityManager->GetAcd(sourceTrunkNode);
                clonedAcd->SetOwner(sourceAcd->GetOwner());
            } else {
                auto* user = securityManager->GetAuthenticatedUser();
                clonedAcd->SetOwner(user);
            }
        }

        // Copy creation time.
        if (factory->ShouldPreserveCreationTime()) {
            clonedTrunkNode->SetCreationTime(sourceTrunkNode->GetCreationTime());
        }

        // Copy modification time.
        if (factory->ShouldPreserveModificationTime()) {
            clonedTrunkNode->SetModificationTime(sourceTrunkNode->GetModificationTime());
        }

        // Copy expiration time.
        auto expirationTime = sourceNode->GetExpirationTime();
        if (factory->ShouldPreserveExpirationTime() && expirationTime) {
            SetExpirationTime(clonedTrunkNode, *expirationTime);
        }

        // Copy expiration timeout.
        auto expirationTimeout = sourceNode->GetExpirationTimeout();
        if (factory->ShouldPreserveExpirationTimeout() && expirationTimeout) {
            SetExpirationTimeout(clonedTrunkNode, *expirationTimeout);
        }

        NodeCreated_.Fire(clonedTrunkNode);

        return clonedTrunkNode;
    }


    void ValidateCreatedNodeTypePermission(EObjectType type)
    {
        // TODO(danilalexeev): YT-24575. Drop this.
        if (GetSequoiaContext() &&
            (type == EObjectType::SequoiaMapNode ||
             type == EObjectType::SequoiaLink))
        {
            return;
        }

        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto* schema = objectManager->GetSchema(type);

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        securityManager->ValidatePermission(schema, EPermission::Create);
    }

    void HydraEnqueueSymlinksToSequoia(NProto::TReqEnqueueSymlinksToSequoia* /*request*/)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        const auto& config = GetDynamicConfig();
        if (!config->EnableSymlinkBackfill) {
            return;
        }

        if (!Bootstrap_->GetConfigManager()->GetConfig()->SequoiaManager->EnableGroundUpdateQueues) {
            YT_TLOG_ALERT("Cannot backfill Cypress symlinks while ground update queues are disabled");
            return;
        }

        std::vector<TVersionedNodeId> linkIds;
        for (auto [nodeId, node] : NodeMap_) {
            // Snapshot branches must not introduce path mappings for their transaction.
            if (node->GetType() != EObjectType::Link ||
                !IsObjectAlive(node->GetTrunkNode()) ||
                !node->GetReachable() ||
                node->GetLockMode() == ELockMode::Snapshot ||
                !ShouldMirrorCypressLink(Bootstrap_, node->As<TLinkNode>()))
            {
                continue;
            }

            linkIds.push_back(nodeId);
            if (std::ssize(linkIds) > config->SymlinkBackfillMaxLinkCount) {
                YT_TLOG_ALERT("Cannot backfill Cypress symlinks: candidate link count exceeds the limit")
                    .With("LinkCountLimit", config->SymlinkBackfillMaxLinkCount);
                return;
            }
        }

        std::sort(linkIds.begin(), linkIds.end());

        int linkCount = 0;
        for (auto nodeId : linkIds) {
            auto* node = GetNode(nodeId)->As<TLinkNode>();
            if (!node->ImmutableSequoiaProperties()) {
                // When a reachable node is branched, it does not produce new resolve rows.
                if (!node->IsTrunk() && node->GetOriginator()->GetReachable()) {
                    continue;
                }

                auto pathRootType = EPathRootType::Other;
                auto path = GetNodePath(node->GetTrunkNode(), node->GetTransaction(), &pathRootType);
                if (pathRootType != EPathRootType::RootNode && pathRootType != EPathRootType::PortalExit) {
                    continue;
                }

                node->ImmutableSequoiaProperties() = std::make_unique<TCypressNode::TImmutableSequoiaProperties>(
                    NYPath::DirNameAndBaseName(path).second,
                    path,
                    node->GetParent()->GetId());
            }

            EnqueueCypressLinkResolveRows(Bootstrap_, node);
            ++linkCount;
        }

        YT_TLOG_INFO("Cypress symlink resolve rows enqueued")
            .With("LinkCount", linkCount);
    }

    void HydraUpdateAccessStatistics(NProto::TReqUpdateAccessStatistics* request) noexcept
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        for (const auto& update : request->updates()) {
            auto nodeId = FromProto<TNodeId>(update.node_id());
            auto* node = FindNode(TVersionedNodeId(nodeId));
            if (!IsObjectAlive(node)) {
                continue;
            }

            auto accessTime = FromProto<TInstant>(update.access_time());
            auto accessCounterDelta = update.access_counter_delta();
            UpdateAccessTimeAndCounter(node, accessTime, accessCounterDelta);
        }
    }

    void UpdateAccessTimeAndCounter(TCypressNode* trunkNode, TInstant accessTime, i64 accessCounterDelta)
    {
        YT_VERIFY(HasMutationContext());

        if (accessTime > trunkNode->GetAccessTime()) {
            trunkNode->SetAccessTime(accessTime);
        }

        i64 accessCounter = trunkNode->GetAccessCounter() + accessCounterDelta;
        trunkNode->SetAccessCounter(accessCounter);
    }

    void HydraTouchNodes(NProto::TReqTouchNodes* request) noexcept
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        for (const auto& update : request->updates()) {
            auto nodeId = FromProto<TNodeId>(update.node_id());
            auto* trunkNode = FindNode(TVersionedNodeId(nodeId));
            if (!IsObjectAlive(trunkNode)) {
                continue;
            }

            if (trunkNode->TryGetExpirationTimeoutProperties()) {
                UpdateTouchTime(trunkNode, FromProto<TInstant>(update.touch_time()));
            }
        }
    }

    void UpdateTouchTime(TCypressNode* trunkNode, TInstant touchTime)
    {
        YT_VERIFY(HasMutationContext());

        if (touchTime > trunkNode->GetTouchTime()) {
            trunkNode->SetTouchTime(touchTime);
        }
        Bootstrap_->GetExpirationTracker()->OnNodeTouched(trunkNode);
    }

    void DoDestroyNodeBeingCreated(TVersionedNodeId versionedNodeId)
    {
        auto nodeId = versionedNodeId.ObjectId;
        auto transactionId = versionedNodeId.TransactionId;

        YT_VERIFY(transactionId);

        auto* currentNode = FindNode(versionedNodeId);

        if (!currentNode) {
            YT_TLOG_ALERT("Trying to destroy branched node, but node does not exist")
                .With("NodeId", nodeId)
                .With("TransactionId", transactionId);
            return;
        }

        auto* trunkNode = currentNode->GetTrunkNode();

        YT_VERIFY(trunkNode->IsForeign() || currentNode->MutableSequoiaProperties()->BeingCreated);

        auto* transaction = currentNode->GetTransaction();

        if (!IsObjectAlive(transaction)) {
            YT_TLOG_ALERT("Trying to destroy branched node, but transaction is not alive")
                .With("NodeId", nodeId)
                .With("TransactionId", transactionId);
            return;
        }

        for (auto nestedTransaction : transaction->NestedTransactions()) {
            if (FindNode({nodeId, nestedTransaction->GetId()})) {
                YT_TLOG_ALERT("Cannot destroy branched node because it has deeper branches")
                    .With("NodeId", nodeId)
                    .With("TargetTransactionId", transactionId)
                    .With("NestedTransactionId", nestedTransaction->GetId());
                return;
            }
        }

        // Trunk should destroy all branches before the native cell sends TReqRemoveObject.
        if (trunkNode->IsExternal()) {
            PostDestroyForeignNodeBeingCreatedRequest(trunkNode, transaction);
        }

        // It's ok to release all locks, because node has just been created.
        while (currentNode && currentNode != trunkNode) {
            auto* currentTransaction = currentNode->GetTransaction();
            auto* originatingNode = currentNode->GetOriginator();

            currentTransaction->BranchedNodes().EraseOrCrash(currentNode);
            DestroyBranchedNode(currentTransaction, currentNode);

            ForceRemoveAllLocksForNode(currentTransaction, trunkNode);

            currentNode = originatingNode;
        }

        if (trunkNode->IsNative()) {
            YT_TLOG_ALERT_IF(
                trunkNode->GetObjectRefCounter(/*flushUnrefs*/ true) > 0,
                "Trunk node has a non-zero reference counter on native cell after branches have been destroyed")
                .With("NodeId", nodeId)
                .With("RefCounter", trunkNode->GetObjectRefCounter());
        } else {
            YT_TLOG_ALERT_IF(
                trunkNode->GetObjectRefCounter(/*flushUnrefs*/ true) != 1,
                "Trunk node's reference counter is not equal to 1 on foreign cell after branches have been destroyed")
                .With("NodeId", nodeId)
                .With("RefCounter", trunkNode->GetObjectRefCounter());
        }
    }

    void HydraCreateForeignNode(NProto::TReqCreateForeignNode* request) noexcept
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        YT_VERIFY(multicellManager->IsSecondaryMaster());

        auto nodeId = FromProto<TObjectId>(request->node_id());
        auto transactionId = FromProto<TTransactionId>(request->transaction_id());

        YT_ASSERT(!transactionId || IsExternalizedTransactionType(TypeFromId(transactionId)));

        auto accountId = FromProto<TAccountId>(request->account_id());
        auto type = FromProto<EObjectType>(request->type());
        auto nativeContentRevision = FromProto<NHydra::TRevision>(request->native_content_revision());
        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        auto* transaction = transactionId
            ? transactionManager->GetTransactionOrThrow(transactionId)
            : nullptr;

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        auto* account = securityManager->GetAccount(accountId);

        auto explicitAttributes = FromProto(request->explicit_node_attributes());
        auto inheritedAttributes = FromProto(request->inherited_node_attributes());

        auto versionedNodeId = TVersionedNodeId(nodeId, transactionId);

        const auto& handler = GetHandler(type);
        auto* trunkNode = CreateNode(
            handler,
            nodeId,
            TCreateNodeContext{
                .ExternalCellTag = NotReplicatedCellTagSentinel,
                .Transaction = transaction,
                .InheritedAttributes = inheritedAttributes.Get(),
                .ExplicitAttributes = explicitAttributes.Get(),
                .Account = account,
                .NativeContentRevision = nativeContentRevision,
            });

        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->RefObject(trunkNode);

        handler->FillAttributes(trunkNode, inheritedAttributes.Get(), explicitAttributes.Get());

        LockNode(trunkNode, transaction, ELockMode::Exclusive);
    }

    void HydraCloneForeignNode(NProto::TReqCloneForeignNode* request) noexcept
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        YT_VERIFY(multicellManager->IsSecondaryMaster());

        auto sourceNodeId = FromProto<TNodeId>(request->source_node_id());
        auto sourceTransactionId = FromProto<TTransactionId>(request->source_transaction_id());
        auto clonedNodeId = FromProto<TNodeId>(request->cloned_node_id());
        auto clonedTransactionId = FromProto<TTransactionId>(request->cloned_transaction_id());
        auto mode = FromProto<ENodeCloneMode>(request->mode());
        auto accountId = FromProto<TAccountId>(request->account_id());
        auto nativeContentRevision = FromProto<NHydra::TRevision>(request->native_content_revision());
        auto schemaId = FromProto<TMasterTableSchemaId>(request->schema_id_hint());
        auto inheritedAttributes = request->has_inherited_node_attributes()
            ? FromProto(request->inherited_node_attributes())
            : CreateEphemeralAttributes();

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        auto* sourceTransaction = sourceTransactionId
            ? transactionManager->FindTransaction(sourceTransactionId)
            : nullptr;
        if (sourceTransactionId && !IsObjectAlive(sourceTransaction)) {
            YT_TLOG_ERROR("Source transaction is not alive")
                .With("SourceNodeId", sourceNodeId)
                .With("ClonedNodeId", clonedNodeId)
                .With("SourceTransactionId", sourceTransactionId)
                .With("ClonedTransactionId", clonedTransactionId)
                .With("Mode", mode);
            return;
        }

        auto* clonedTransaction = clonedTransactionId
            ? transactionManager->FindTransaction(clonedTransactionId)
            : nullptr;
        if (clonedTransactionId && !IsObjectAlive(clonedTransaction)) {
            YT_TLOG_ALERT("Cloned transaction is not alive")
                .With("SourceNodeId", sourceNodeId)
                .With("ClonedNodeId", clonedNodeId)
                .With("SourceTransactionId", sourceTransactionId)
                .With("ClonedTransactionId", clonedTransactionId)
                .With("Mode", mode);
            return;
        }

        auto* sourceTrunkNode = FindNode(TVersionedObjectId(sourceNodeId));
        if (!IsObjectAlive(sourceTrunkNode)) {
            YT_TLOG_DEBUG("Attempted to clone a non-alive foreign node")
                .With("SourceNodeId", sourceNodeId)
                .With("ClonedNodeId", clonedNodeId)
                .With("SourceTransactionId", sourceTransactionId)
                .With("ClonedTransactionId", clonedTransactionId)
                .With("Mode", mode);
            return;
        }

        auto* sourceNode = GetVersionedNode(sourceTrunkNode, sourceTransaction);

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        auto* account = securityManager->GetAccount(accountId);

        auto factory = CreateNodeFactory(
            /*shard*/ nullptr,
            clonedTransaction,
            account,
            TNodeFactoryOptions(),
            sourceTrunkNode,
            NYPath::TYPath());

        auto* clonedTrunkNode = DoCloneNode(
            sourceNode,
            factory.get(),
            clonedNodeId,
            mode,
            inheritedAttributes.Get());

        // NB: Schema needs to be set here because cloned table's native cell is different from original's.
        if (schemaId) {
            YT_VERIFY(IsTableType(clonedTrunkNode->GetType()));

            const auto& tableManager = Bootstrap_->GetTableManager();
            auto* table = clonedTrunkNode->As<TTableNode>();

            tableManager->SetTableSchemaOrCrash(table, schemaId);
        }

        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->RefObject(clonedTrunkNode);

        clonedTrunkNode->SetNativeContentRevision(nativeContentRevision);

        const auto& handler = GetHandler(sourceNode);
        handler->FillAttributes(clonedTrunkNode, inheritedAttributes.Get(), nullptr);

        LockNode(clonedTrunkNode, clonedTransaction, ELockMode::Exclusive);

        factory->Commit();

        YT_TLOG_DEBUG("Foreign node cloned")
            .With("SourceNodeId", TVersionedNodeId(sourceNodeId, sourceTransactionId))
            .With("ClonedNodeId", TVersionedNodeId(clonedNodeId, clonedTransactionId))
            .With("Account", account->GetName());
    }

    void HydraLockForeignNode(NProto::TReqLockForeignNode* request) noexcept
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        YT_VERIFY(multicellManager->IsSecondaryMaster());

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto nodeId = FromProto<TNodeId>(request->node_id());

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        auto* transaction = transactionManager->FindTransaction(transactionId);
        if (!IsObjectAlive(transaction)) {
            YT_TLOG_ALERT("Lock transaction is missing")
                .With("NodeId", nodeId)
                .With("TransactionId", transactionId);
            return;
        }

        auto* trunkNode = FindNode(TVersionedObjectId(nodeId));
        if (!IsObjectAlive(trunkNode)) {
            YT_TLOG_ALERT("Lock node is missing")
                .With("NodeId", nodeId)
                .With("TransactionId", transactionId);
            return;
        }

        TLockRequest lockRequest;
        if (request->has_child_key()) {
            lockRequest = TLockRequest::MakeSharedChild(request->child_key());
        } else if (request->has_attribute_key()) {
            lockRequest = TLockRequest::MakeSharedAttribute(request->attribute_key());
        } else {
            lockRequest = TLockRequest(static_cast<ELockMode>(request->mode()));
        }
        lockRequest.Timestamp = static_cast<TTimestamp>(request->timestamp());

        auto checkResult = CheckLock(
            trunkNode,
            transaction,
            lockRequest,
            /*recursive*/ false);
        Visit(checkResult,
            [&] (const TCheckLockSuccess&) {
                auto* lock = DoCreateLock(trunkNode, transaction, lockRequest, false);
                DoAcquireLock(lock);
            },
            [&] (const auto& error) {
                YT_TLOG_ALERT("Cannot lock foreign node")
                    .With("NodeId", nodeId)
                    .With("TransactionId", transactionId)
                    .With("Mode", lockRequest.Mode)
                    .With("Key", lockRequest.Key)
                    .With(error.Error);
            });
    }

    void HydraUnlockForeignNode(NProto::TReqUnlockForeignNode* request) noexcept
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        YT_VERIFY(multicellManager->IsSecondaryMaster());

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto nodeId = FromProto<TNodeId>(request->node_id());
        auto explicitOnly = request->explicit_only();

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        auto* transaction = transactionManager->FindTransaction(transactionId);
        if (!IsObjectAlive(transaction)) {
            YT_TLOG_ALERT("Unlock transaction is missing")
                .With("NodeId", nodeId)
                .With("TransactionId", transactionId);
            return;
        }

        auto* trunkNode = FindNode(TVersionedObjectId(nodeId));
        if (!IsObjectAlive(trunkNode)) {
            YT_TLOG_ALERT("Unlock node is missing")
                .With("NodeId", nodeId)
                .With("TransactionId", transactionId);
            return;
        }

        auto error = CheckUnlock(trunkNode, transaction, false, explicitOnly);
        if (!error.IsOK()) {
            YT_TLOG_ALERT("Cannot unlock foreign node")
                .With("NodeId", nodeId)
                .With("TransactionId", transactionId)
                .With(error);
            return;
        }

        if (IsUnlockRedundant(trunkNode, transaction, explicitOnly)) {
            return;
        }

        DoUnlockNode(trunkNode, transaction, explicitOnly);
    }

    void HydraCommitMergeToTrunkAndUnlockNode(
        TTransaction* /*transaction*/,
        NApi::NNative::NProto::TReqMergeToTrunkAndUnlockNode* request,
        const TTransactionCommitOptions& /*commitOptions*/)
    {
        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto nodeId = FromProto<TNodeId>(request->node_id());
        auto versionedId = TVersionedNodeId(nodeId, transactionId);

        auto* currentNode = FindNode(versionedId);
        if (!currentNode) {
            YT_TLOG_DEBUG("Manual node unbranching failed; no such node")
                .With("NodeId", versionedId);
            return;
        }

        if (currentNode->IsExternal()) {
            YT_TLOG_ALERT("Manual node unbranching failed: node is external")
                .With("NodeId", versionedId);
            return;
        }

        auto* transaction = currentNode->GetTransaction();
        if (!transaction) {
            YT_TLOG_DEBUG("Manual node unbranching failed: no such transaction")
                .With("NodeId", versionedId);
            return;
        }

        for (auto nestedTransaction : transaction->NestedTransactions()) {
            if (auto* branch = FindNode({nodeId, nestedTransaction->GetId()})) {
                if (branch->GetLockMode() != ELockMode::Snapshot) {
                    YT_TLOG_ALERT("Manual node unbranching failed: node has deeper branches")
                        .With("NodeId", nodeId)
                        .With("TargetTransactionId", transactionId)
                        .With("NestedTransactionId", nestedTransaction->GetId());
                }
                return;
            }
        }

        YT_TLOG_DEBUG("Manually unlocking and merging Cypress node")
            .With("NodeId", versionedId);
        auto* trunkNode = currentNode->GetTrunkNode();

        while (currentNode && currentNode != trunkNode) {
            auto* currentTransaction = currentNode->GetTransaction();
            currentNode = MergeParticularBranchedNode(currentTransaction, currentNode);
            ForceRemoveAllLocksForNode(currentTransaction, trunkNode);
        }
    }

    // COMPAT(h0pless): FixSchemaDivergence.
    void HydraSetTableSchemas(NProto::TReqSetTableSchemas* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        YT_TLOG_DEBUG("Correcting schemas")
            .With("RequestSize", request->subrequests_size());

        const auto& tableManager = Bootstrap_->GetTableManager();
        for (const auto& subrequest : request->subrequests()) {
            auto nodeId = FromProto<TNodeId>(subrequest.node_id());
            auto transactionId = FromProto<TTransactionId>(subrequest.transaction_id());
            auto schemaId = FromProto<TMasterTableSchemaId>(subrequest.schema_id());

            auto effectiveTransactionId = transactionId;
            auto transactionType = TypeFromId(transactionId);
            if (IsCypressTransactionType(transactionType)) {
                auto nativeCellTag = CellTagFromId(nodeId);
                effectiveTransactionId = NTransactionClient::MakeExternalizedTransactionId(transactionId, nativeCellTag);
            }
            auto* node = FindNode(TVersionedNodeId{nodeId, effectiveTransactionId});

            if (!node) {
                // This can happen when a node is still a zombie on the native cell, but was already destroyed on the external.
                YT_TLOG_ALERT("Received SetTableSchemas request for a non-existing node")
                    .With("NodeId", TVersionedNodeId{nodeId, effectiveTransactionId})
                    .With("SchemaId", schemaId);
                continue;
            }

            YT_VERIFY(IsTableType(node->GetType()));

            auto* table = node->As<TTableNode>();
            auto currentSchema = table->GetSchema();
            auto* expectedSchema = tableManager->FindMasterTableSchema(schemaId);

            if (currentSchema->GetId() != expectedSchema->GetId()) {
                YT_TLOG_ALERT("Resetting potentially broken schema")
                    .With("TableId", table->GetVersionedId())
                    .With("CurrentSchemaId", currentSchema->GetId())
                    .With("ExpectedSchemaId", expectedSchema->GetId());

                YT_VERIFY(IsObjectAlive(expectedSchema));
                tableManager->SetTableSchema(table, expectedSchema);
            }
        }
    }

    void HydraDestroyForeignNodeBeingCreated(NProto::TReqDestroyForeignNodeBeingCreated* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto nodeId = FromProto<TNodeId>(request->node_id());

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        auto* transaction = transactionManager->FindTransaction(transactionId);
        if (!IsObjectAlive(transaction)) {
            YT_TLOG_ALERT("Failed to find transaction to remove branched node")
                .With("NodeId", nodeId)
                .With("TransactionId", transactionId);
            return;
        }

        auto* trunkNode = FindNode(TVersionedObjectId(nodeId));
        YT_VERIFY(trunkNode->IsForeign());

        if (!IsObjectAlive(trunkNode)) {
            YT_TLOG_ALERT("Failed to find trunk node to remove branched node")
                .With("NodeId", nodeId)
                .With("TransactionId", transactionId);
            return;
        }

        DoDestroyNodeBeingCreated(TVersionedNodeId(nodeId, transactionId));
    }

    const TDynamicCypressManagerConfigPtr& GetDynamicConfig() const
    {
        const auto& configManager = Bootstrap_->GetConfigManager();
        return configManager->GetConfig()->CypressManager;
    }

    void OnDynamicConfigChanged(TDynamicClusterConfigPtr oldConfig)
    {
        const auto& config = GetDynamicConfig();
        RecursiveResourceUsageCache_->SetExpirationTimeout(
            config->RecursiveResourceUsageCacheExpirationTimeout);

        if (IsActiveLeader() &&
            !oldConfig->CypressManager->EnableSymlinkBackfill &&
            config->EnableSymlinkBackfill)
        {
            YT_UNUSED_FUTURE(CreateMutation(
                Bootstrap_->GetHydraFacade()->GetHydraManager(),
                NProto::TReqEnqueueSymlinksToSequoia{})
                ->CommitAndLog(Logger()));
        }

        if (oldConfig->CypressManager->CheckPendingLocksAfterPrelockRelease &&
            !GetDynamicConfig()->CheckPendingLocksAfterPrelockRelease)
        {
            YT_TLOG_ALERT("Some pending locks waiting on prelocks may never become acquired");
        }
    }
};

DEFINE_ENTITY_MAP_ACCESSORS(TCypressManager, Node, TCypressNode, NodeMap_);
DEFINE_ENTITY_MAP_ACCESSORS(TCypressManager, Lock, TLock, LockMap_);
DEFINE_ENTITY_MAP_ACCESSORS(TCypressManager, Shard, TCypressShard, ShardMap_);
DEFINE_ENTITY_MAP_ACCESSORS(TCypressManager, AccessControlObject, TAccessControlObject, AccessControlObjectMap_);
DEFINE_ENTITY_MAP_ACCESSORS(TCypressManager, AccessControlObjectNamespace, TAccessControlObjectNamespace, AccessControlObjectNamespaceMap_);

////////////////////////////////////////////////////////////////////////////////

TCypressManager::TNodeMapTraits::TNodeMapTraits(TCypressManager* owner)
    : Owner_(owner)
{ }

std::unique_ptr<TCypressNode> TCypressManager::TNodeMapTraits::Create(TVersionedNodeId id) const
{
    auto type = TypeFromId(id.ObjectId);
    const auto& handler = Owner_->GetHandler(type);
    // This cell tag is fake and will be overwritten on load
    // (unless this is a pre-multicell snapshot, in which case NotReplicatedCellTagSentinel is just what we want).
    return handler->Instantiate(id, NotReplicatedCellTagSentinel);
}

////////////////////////////////////////////////////////////////////////////////

TNodeTypeHandler::TNodeTypeHandler(
    TCypressManager* owner,
    INodeTypeHandlerPtr underlyingHandler)
    : TObjectTypeHandlerBase(owner->Bootstrap_)
    , Owner_(owner)
    , UnderlyingHandler_(underlyingHandler)
{ }

void TNodeTypeHandler::DoZombifyObject(TCypressNode* node) noexcept
{
    Owner_->ZombifyNode(node);
}

void TNodeTypeHandler::DoDestroyObject(TCypressNode* node) noexcept
{
    Owner_->DestroyNode(node);
}

void TNodeTypeHandler::DoRecreateObjectAsGhost(TCypressNode* node) noexcept
{
    Owner_->RecreateNodeAsGhost(node);
}

std::string TNodeTypeHandler::DoGetName(const TCypressNode* node)
{
    return FormatCypressNodeName(DoGetPath(node));
}

NYPath::TYPath TNodeTypeHandler::DoGetPath(const TCypressNode* node)
{
    return Owner_->GetNodePath(node->GetTrunkNode(), node->GetTransaction());
}

////////////////////////////////////////////////////////////////////////////////

TLockTypeHandler::TLockTypeHandler(TCypressManager* owner)
    : TObjectTypeHandlerWithMapBase(owner->Bootstrap_, &owner->LockMap_)
{ }

////////////////////////////////////////////////////////////////////////////////

ICypressManagerPtr CreateCypressManager(TBootstrap* bootstrap)
{
    return New<TCypressManager>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressServer
