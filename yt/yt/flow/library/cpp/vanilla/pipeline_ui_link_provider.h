#pragma once

#include <yt/yt/core/ypath/public.h>

#include <util/generic/strbuf.h>

#include <functional>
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

//! Maps the pipeline cluster connection string and Cypress path to the pipeline graph link,
//! or to nothing when the pipeline has no UI page.
using TPipelineUiLinkProvider = std::function<std::optional<TPipelineUiLink>(
    const std::string& pipelineCluster,
    const NYPath::TYPath& pipelinePath)>;

//! Installs the provider. Must be called before any reads and stay fixed for the duration of normal use.
void SetPipelineUiLinkProvider(TPipelineUiLinkProvider provider);

//! Empty when no provider is installed (e.g. in the opensource build).
const TPipelineUiLinkProvider& GetPipelineUiLinkProvider();

//! Trusted deployment setting that, when present, replaces the installed provider: a nonempty value is
//! the Flow UI origin or path prefix preceding `/<cluster>/flows/graph`, an empty value disables the link.
constexpr TStringBuf FlowUiBaseUrlEnvName = "YT_FLOW_UI_BASE_URL";

//! Empty when #FlowUiBaseUrlEnvName is unset; otherwise the provider selected by its value.
TPipelineUiLinkProvider GetConfiguredPipelineUiLinkProvider();

//! Builds `<uiBaseUrl>/<cluster>/flows/graph?path=<pipelinePath>`, where an empty #uiBaseUrl yields a
//! same-origin link. Nothing when the cluster name cannot be inferred, the path is empty, or a nonempty
//! #uiBaseUrl is not a credential-free HTTP(S) URL or root-relative path without query or fragment.
std::optional<TPipelineUiLink> BuildPipelineUiGraphLink(
    TStringBuf uiBaseUrl,
    const std::string& pipelineCluster,
    const NYPath::TYPath& pipelinePath);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
