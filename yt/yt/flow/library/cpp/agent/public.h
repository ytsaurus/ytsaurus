#pragma once

#include <yt/yt/core/misc/public.h>

namespace NYT::NFlow::NAgent {

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TFlowAgentConfig)
DECLARE_REFCOUNTED_CLASS(TFlowAgentSnapshotReconciler)
DECLARE_REFCOUNTED_CLASS(TFlowAgentPoller)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NAgent
