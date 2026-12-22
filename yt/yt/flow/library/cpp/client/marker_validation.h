#pragma once

#include "public.h"

#include <yt/yt/core/ytree/public.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

//! Validates the mutable pipeline-format marker in a node's Cypress |attributes|.
//!
//! A missing or non-integer marker throws NotAFlowPipeline. An integer marker
//! other than the currently supported version throws UnsupportedFlowPipelineFormat.
i64 ValidatePipelineFormatVersion(const NYTree::IAttributeDictionary& attributes);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
