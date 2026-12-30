#include "plugin_node_type_handler.h"

#include "config.h"
#include "helpers.h"
#include "plugin_manager.h"
#include "plugin_node.h"
#include "plugin_node_proxy.h"

#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/multicell_manager.h>

#include <yt/yt/server/master/cypress_server/cypress_manager.h>
#include <yt/yt/server/master/cypress_server/node_detail.h>
#include <yt/yt/server/master/cypress_server/shard.h>

#include <yt/yt/server/master/security_server/security_manager.h>

#include <yt/yt/client/object_client/helpers.h>

namespace NYT::NPluginServer {

using namespace NCellMaster;
using namespace NCypressServer;
using namespace NObjectClient;
using namespace NSecurityServer;
using namespace NTransactionServer;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

class TPluginNodeTypeHandler
    : public TCypressNodeTypeHandlerBase<TPluginNode>
{
public:
    using TCypressNodeTypeHandlerBase<TPluginNode>::TCypressNodeTypeHandlerBase;

    EObjectType GetObjectType() const override
    {
        return EObjectType::Plugin;
    }

    ENodeType GetNodeType() const override
    {
        return ENodeType::Entity;
    }

private:
    using TBase = TCypressNodeTypeHandlerBase<TPluginNode>;

    void DoSetReachable(TPluginNode* node) override
    {
        TBase::DoSetReachable(node);

        GetBootstrap()->GetPluginManager()->OnNodeReachable(node);
    }

    void DoSetUnreachable(TPluginNode* node) override
    {
        TBase::DoSetUnreachable(node);

        GetBootstrap()->GetPluginManager()->EnqueueEvent(node, EPluginEventType::Remove);
    }

    std::unique_ptr<TPluginNode> DoCreate(
        TVersionedNodeId id,
        const TCreateNodeContext& context) override
    {
        const auto& config = GetBootstrap()->GetConfigManager()->GetConfig()->PluginManager;
        if (!config->AllowCreatePlugins) {
            THROW_ERROR_EXCEPTION("Plugin creation is disabled");
        }

        if (IsSequoiaId(id.ObjectId) ||
            (context.ServiceTrunkNode && context.ServiceTrunkNode->IsSequoia()))
        {
            THROW_ERROR_EXCEPTION("Plugin nodes are not supported in Sequoia");
        }

        if (context.Shard &&
            context.Shard->GetRoot() &&
            context.Shard->GetRoot()->GetType() == EObjectType::PortalExit)
        {
            THROW_ERROR_EXCEPTION("Plugin nodes cannot be created inside portals");
        }

        if (context.Transaction) {
            THROW_ERROR_EXCEPTION("Plugin nodes do not support transactions");
        }

        // Plugin type usage is only validated on the primary cell for now.
        if (GetBootstrap()->GetMulticellManager()->IsSecondaryMaster()) {
            THROW_ERROR_EXCEPTION("Plugin nodes can only be created on the primary master cell");
        }

        auto pluginType = context.ExplicitAttributes->GetAndRemove<std::string>("plugin_type");
        const auto& registeredTypes = config->RegisteredPluginTypes;
        if (!registeredTypes.contains(pluginType)) {
            THROW_ERROR_EXCEPTION("Plugin type %Qv is not registered", pluginType);
        }

        auto* intendedParentNode = context.ServiceTrunkNode;
        if (context.UnresolvedPathSuffix.empty()) {
            // An empty suffix means replacing the service node.
            intendedParentNode = intendedParentNode->GetParent();
        }
        GetBootstrap()->GetSecurityManager()->ValidatePermission(
            intendedParentNode,
            EPermission::Administer);

        auto node = TBase::DoCreate(id, context);
        node->SetPluginType(std::move(pluginType));
        // Cypress IDs already include the cell tag and mutation version. Retain the
        // initial ID independently of the Cypress objects subsequently created by moves.
        node->SetPluginId(node->GetId());
        GetBootstrap()->GetPluginManager()->OnNodeCreated(node.get());
        return node;
    }

    void DoDestroy(TPluginNode* node) override
    {
        // A failed clone may be destroyed before its plugin type is assigned and counted.
        if (!node->GetPluginType().empty()) {
            GetBootstrap()->GetPluginManager()->OnNodeDestroyed(node);
        }

        TBase::DoDestroy(node);
    }

    ICypressNodeProxyPtr DoGetProxy(
        TPluginNode* trunkNode,
        TTransaction* transaction) override
    {
        // Parent enumeration constructs child proxies under a transaction.
        // Direct transactional requests are rejected by the plugin proxy.
        return CreatePluginNodeProxy(
            GetBootstrap(),
            &Metadata_,
            transaction,
            trunkNode);
    }

    void DoClone(
        TPluginNode* sourceNode,
        TPluginNode* clonedTrunkNode,
        IAttributeDictionary* inheritedAttributes,
        ICypressNodeFactory* factory,
        ENodeCloneMode mode,
        TAccount* account) override
    {
        if (factory->GetTransaction()) {
            THROW_ERROR_EXCEPTION("Plugin nodes do not support transactions");
        }

        if (mode == ENodeCloneMode::Copy && GetBootstrap()->GetMulticellManager()->IsSecondaryMaster()) {
            THROW_ERROR_EXCEPTION("Plugin nodes can only be created on the primary master cell");
        }

        if (GetBootstrap()->GetPluginManager()->IsNodeBeingCloned(sourceNode->GetId())) {
            THROW_ERROR_EXCEPTION("Plugin node is the source of a pending copy or move")
                .With("node_id", sourceNode->GetId());
        }

        ValidateActive(sourceNode);

        if (sourceNode->GetTrunkNode()->GetShard() != clonedTrunkNode->GetShard()) {
            THROW_ERROR_EXCEPTION("Cross-shard copying of plugin nodes is not supported");
        }
        if (mode != ENodeCloneMode::Copy && mode != ENodeCloneMode::Move) {
            THROW_ERROR_EXCEPTION("Unsupported plugin node clone mode %Qlv", mode);
        }

        const auto& pluginType = sourceNode->GetPluginType();
        const auto& registeredTypes = GetBootstrap()->GetConfigManager()->GetConfig()->PluginManager->RegisteredPluginTypes;
        auto it = registeredTypes.find(pluginType);
        if (it == registeredTypes.end()) {
            THROW_ERROR_EXCEPTION("Plugin type %Qv is not registered", pluginType);
        }
        const auto& config = it->second;
        if ((mode == ENodeCloneMode::Copy && !config->SupportsCopy) ||
            (mode == ENodeCloneMode::Move && !config->SupportsMove))
        {
            THROW_ERROR_EXCEPTION("Plugin type %Qv does not support %Qlv", pluginType, mode);
        }

        TBase::DoClone(sourceNode, clonedTrunkNode, inheritedAttributes, factory, mode, account);

        clonedTrunkNode->SetPluginType(sourceNode->GetPluginType());
        GetBootstrap()->GetPluginManager()->OnNodeCreated(clonedTrunkNode);
        clonedTrunkNode->RemoteAddressOverride() = sourceNode->RemoteAddressOverride();
        clonedTrunkNode->SetPluginId(mode == ENodeCloneMode::Move
            ? sourceNode->GetPluginId()
            : clonedTrunkNode->GetId());

        // Keep clone context in the event; DoSetReachable fills in the destination path.
        GetBootstrap()->GetPluginManager()->EnqueueEvent(
            clonedTrunkNode,
            mode == ENodeCloneMode::Copy ? EPluginEventType::Copy : EPluginEventType::Move,
            NPlugin::TPluginNodeDescriptor{
                .NodeId = sourceNode->GetId(),
                .PluginId = sourceNode->GetPluginId(),
                .PathToPlugin = GetBootstrap()->GetCypressManager()->GetNodePath(sourceNode->GetTrunkNode(), /*transaction*/ nullptr),
            });
    }

    void DoSerializeNode(
        TPluginNode* /*node*/,
        TSerializeNodeContext* /*context*/) override
    {
        THROW_ERROR_EXCEPTION("Cross-shard copying of plugin nodes is not supported");
    }

    void DoMaterializeNode(
        TPluginNode* /*trunkNode*/,
        TMaterializeNodeContext* /*context*/) override
    {
        THROW_ERROR_EXCEPTION("Cross-shard copying of plugin nodes is not supported");
    }
};

////////////////////////////////////////////////////////////////////////////////

INodeTypeHandlerPtr CreatePluginNodeTypeHandler(TBootstrap* bootstrap)
{
    return New<TPluginNodeTypeHandler>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPluginServer
