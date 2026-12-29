#pragma once

#include <yt/yt/core/ytree/public.h>

namespace NYT::NPluginServer {

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TPluginTypeConfig)
DECLARE_REFCOUNTED_STRUCT(TDynamicPluginManagerConfig)
DECLARE_REFCOUNTED_STRUCT(IPluginManager)

class TPluginNode;

DEFINE_ENUM(EPluginState,
    (BeingCreated)
    (Active)
    (BeingRemoved)
    (Broken)
);

DEFINE_ENUM(EPluginEventType,
    (Create)
    (Remove)
    (Copy)
    (Move)
);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPluginServer
