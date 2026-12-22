#pragma once

#include <yt/yt/core/misc/public.h>

namespace NYT::NFlow::NAgentServer {

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TFlowAgentBootstrapConfig)
DECLARE_REFCOUNTED_STRUCT(TFlowAgentStateConfig)
DECLARE_REFCOUNTED_STRUCT(TFlowAgentClusterConfig)
DECLARE_REFCOUNTED_STRUCT(IBootstrap)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NAgentServer
