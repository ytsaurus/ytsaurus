#pragma once

#include "public.h"

#include <yt/yt/server/master/cypress_server/node.h>

#include <yt/yt/core/yson/string.h>

namespace NYT::NPluginServer {

////////////////////////////////////////////////////////////////////////////////

class TPluginNode
    : public NCypressServer::TCypressNode
{
public:
    DEFINE_BYVAL_RW_PROPERTY(std::string, PluginType);
    DEFINE_BYVAL_RW_PROPERTY(TGuid, PluginId);
    DEFINE_BYVAL_RW_PROPERTY(EPluginState, PluginState, EPluginState::BeingCreated);
    DEFINE_BYVAL_RW_PROPERTY(std::optional<i64>, OngoingEventId);
    DEFINE_BYREF_RW_PROPERTY(NYson::TYsonString, RemoteAddressOverride);

public:
    using TCypressNode::TCypressNode;

    NYTree::ENodeType GetNodeType() const override;

private:
    PHOENIX_DECLARE_POLYMORPHIC_TYPE(TPluginNode, 0x7db092a3);
};

DEFINE_MASTER_OBJECT_TYPE(TPluginNode)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPluginServer
