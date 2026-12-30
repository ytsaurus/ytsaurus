#include "plugin_node.h"

#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/core/phoenix/type_def.h>

namespace NYT::NPluginServer {

using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

ENodeType TPluginNode::GetNodeType() const
{
    return ENodeType::Entity;
}

void TPluginNode::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TCypressNode>();

    PHOENIX_REGISTER_FIELD(1, PluginType_);
    PHOENIX_REGISTER_FIELD(2, PluginState_);
    PHOENIX_REGISTER_FIELD(3, PluginId_);
    PHOENIX_REGISTER_FIELD(4, OngoingEventId_);
    PHOENIX_REGISTER_FIELD(5, RemoteAddressOverride_);
}

PHOENIX_DEFINE_TYPE(TPluginNode);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPluginServer
