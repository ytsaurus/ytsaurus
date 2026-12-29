#pragma once

#include "public.h"

#include <yt/yt/server/master/cell_master/public.h>

#include <yt/yt/client/cypress_client/public.h>

#include <yt/yt/library/plugin/plugin_node_descriptor.h>

namespace NYT::NPluginServer {

////////////////////////////////////////////////////////////////////////////////

struct IPluginManager
    : public virtual TRefCounted
{
    virtual void Initialize() = 0;

    virtual void EnqueueEvent(
        TPluginNode* node,
        EPluginEventType type,
        std::optional<NPlugin::TPluginNodeDescriptor> sourceDescriptor = std::nullopt) = 0;

    virtual void OnNodeCreated(TPluginNode* node) = 0;
    virtual void OnNodeDestroyed(TPluginNode* node) = 0;
    virtual void OnNodeReachable(TPluginNode* node) = 0;
    virtual void RollbackLastClone(TPluginNode* node) = 0;

    //! References held by pending events, for Cypress invariant checks.
    virtual THashMap<NCypressClient::TNodeId, int> GetNodeRefCounters() const = 0;

    //! Returns whether a pending copy or move blocks operations on this source node.
    //! Only Move exempts the mutation that enqueued it.
    virtual bool IsNodeBeingCloned(NCypressClient::TNodeId nodeId) const = 0;

    virtual NYTree::IYPathServicePtr GetOrchidService() = 0;
};

DEFINE_REFCOUNTED_TYPE(IPluginManager)

IPluginManagerPtr CreatePluginManager(NCellMaster::TBootstrap* bootstrap);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPluginServer
