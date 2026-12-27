#pragma once

#include "public.h"

namespace NYT::NSecurityServer {

////////////////////////////////////////////////////////////////////////////////

//! #getChildren returns (raw child key, child ID) pairs.
//! #visitNode receives (node ID, escaped relative path) for each node below the subtree root.
template <class TGetChildren, class TVisitNode>
void VisitSubtreeWithRelativePaths(
    NObjectClient::TObjectId rootNodeId,
    const TGetChildren& getChildren,
    const TVisitNode& visitNode);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSecurityServer

#define ACCESS_LOG_HELPERS_INL_H_
#include "access_log_helpers-inl.h"
#undef ACCESS_LOG_HELPERS_INL_H_
