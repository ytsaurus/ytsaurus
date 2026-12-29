#include "helpers.h"

#include "plugin_node.h"

#include <yt/yt/core/misc/error.h>

namespace NYT::NPluginServer {

////////////////////////////////////////////////////////////////////////////////

void ValidateNotBroken(const TPluginNode* node)
{
    if (node->GetPluginState() == EPluginState::Broken) {
        THROW_ERROR_EXCEPTION("Plugin node is broken")
            .With("node_id", node->GetId())
            .With("plugin_id", node->GetPluginId());
    }
}

void ValidateActive(const TPluginNode* node)
{
    if (node->GetPluginState() != EPluginState::Active) {
        THROW_ERROR_EXCEPTION("Plugin node is not active")
            .With("node_id", node->GetId())
            .With("state", node->GetPluginState());
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPluginServer
