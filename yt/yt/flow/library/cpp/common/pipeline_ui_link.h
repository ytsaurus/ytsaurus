#pragma once

#include <yt/yt/core/ypath/public.h>

#include <util/generic/strbuf.h>

#include <optional>
#include <string>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

struct TPipelineUiLink
{
    std::string Href;
    //! Cluster label shown next to the pipeline path in the link text.
    std::string Cluster;
};

//! Builds a root-relative graph link for the pipeline, if its cluster name and path are known.
std::optional<TPipelineUiLink> BuildPipelineUiGraphLink(
    const std::string& pipelineCluster,
    const NYPath::TYPath& pipelinePath);

//! Appends an encoded, normalized root-relative link to the first configured base URL.
//! Checks |uiBaseUrl|, YT_FLOW_UI_BASE_URL and the build default in that order.
//! Returns no URL if the selected base is missing or invalid, or |link| is not root-relative.
//! The base must be an HTTP(S) URL without credentials, a query or a fragment.
std::optional<std::string> BuildAbsoluteFlowUiUrl(
    const TPipelineUiLink& link,
    std::optional<TStringBuf> uiBaseUrl = std::nullopt);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
