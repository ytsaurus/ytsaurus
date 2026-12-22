#include "pipeline_ui_link.h"

#include "internal_urls.h"

#include <yt/yt/client/cache/rpc.h>

#include <yt/yt/core/http/http.h>

#include <yt/yt/core/net/address.h>

#include <library/cpp/string_utils/quote/quote.h>

#include <library/cpp/yt/string/format.h>

#include <util/generic/algorithm.h>

#include <util/string/ascii.h>
#include <util/string/strip.h>
#include <util/string/subst.h>

#include <util/system/env.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

namespace {

bool IsSafePathSegment(TStringBuf segment)
{
    return !segment.empty() && AllOf(segment, [] (char symbol) {
        return IsAsciiAlnum(symbol) || symbol == '-' || symbol == '_';
    });
}

bool IsSafeUiBaseUrl(TStringBuf uiBaseUrl)
{
    if (AnyOf(uiBaseUrl, [] (unsigned char symbol) {
            return symbol <= ' ' || symbol >= 0x7f || symbol == '\\' || symbol == '@' || symbol == '?' || symbol == '#';
        })) {
        return false;
    }
    NHttp::TUrlRef url;
    try {
        url = NHttp::ParseUrl(uiBaseUrl);
    } catch (const std::exception&) {
        return false;
    }
    return (AsciiEqualsIgnoreCase(url.Protocol, "http") || AsciiEqualsIgnoreCase(url.Protocol, "https")) &&
        !url.Host.empty() &&
        url.User.empty();
}

} // namespace

std::optional<TPipelineUiLink> BuildPipelineUiGraphLink(
    const std::string& pipelineCluster,
    const NYPath::TYPath& pipelinePath)
{
    if (pipelinePath.empty()) {
        return std::nullopt;
    }

    auto clusterUrl = NClient::NCache::ExtractClusterAndProxyRole(pipelineCluster).first;
    clusterUrl.SkipPrefix("https://");
    auto cluster = NNet::InferYTClusterFromClusterUrl(clusterUrl);
    if (!cluster || !IsSafePathSegment(*cluster)) {
        return std::nullopt;
    }

    TString encodedPath(pipelinePath);
    Quote(encodedPath, "");
    SubstGlobal(encodedPath, "+", "%20");
    return TPipelineUiLink{
        .Href = Format("/%v/flows/graph?path=%v", *cluster, encodedPath),
        .Cluster = *cluster,
    };
}

std::optional<std::string> BuildAbsoluteFlowUiUrl(
    const TPipelineUiLink& link,
    std::optional<TStringBuf> uiBaseUrl)
{
    const auto base = uiBaseUrl
        ? TString(*uiBaseUrl)
        : GetEnv("YT_FLOW_UI_BASE_URL", TString(NInternalUrls::YtUrlPrefix));
    if (base.empty() || !IsSafeUiBaseUrl(base)) {
        return std::nullopt;
    }

    if (!link.Href.starts_with('/') || link.Href.starts_with("//")) {
        return std::nullopt;
    }

    return StripStringRight(base, EqualsStripAdapter('/')) + link.Href;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
