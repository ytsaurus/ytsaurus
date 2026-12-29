#pragma once

#include <yt/yt/library/plugin/proto/plugin_ypath.pb.h>

#include <yt/yt/core/ytree/ypath_client.h>

namespace NYT::NPlugin {

////////////////////////////////////////////////////////////////////////////////

struct TPluginYPathProxy
{
    DEFINE_YPATH_PROXY(Plugin);

    // Internal request; deliberately not registered as a driver command.
    DEFINE_YPATH_PROXY_METHOD(NProto, Locate);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPlugin
