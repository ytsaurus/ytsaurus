#include "pipeline_ui_link_provider.h"
#include "pipeline_ui_link_provider_detail.h"

#include <yt/yt/client/cache/rpc.h>

#include <yt/yt/core/http/http.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/net/address.h>

#include <library/cpp/string_utils/quote/quote.h>
#include <library/cpp/yt/string/format.h>

#include <util/generic/algorithm.h>
#include <util/string/ascii.h>
#include <util/string/subst.h>
#include <util/system/env.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

namespace {

static const NLogging::TLogger Logger("FlowPipelineUiLink");

TPipelineUiLinkProvider& PipelineUiLinkProvider()
{
    static TPipelineUiLinkProvider provider = NDetail::CreateDefaultPipelineUiLinkProvider();
    return provider;
}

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
    if (url.Protocol.empty()) {
        return uiBaseUrl.StartsWith('/') && !uiBaseUrl.StartsWith("//");
    }
    return (AsciiEqualsIgnoreCase(url.Protocol, "http") || AsciiEqualsIgnoreCase(url.Protocol, "https")) &&
        !url.Host.empty() &&
        url.User.empty();
}

} // namespace

void SetPipelineUiLinkProvider(TPipelineUiLinkProvider provider)
{
    PipelineUiLinkProvider() = std::move(provider);
}

const TPipelineUiLinkProvider& GetPipelineUiLinkProvider()
{
    return PipelineUiLinkProvider();
}

TPipelineUiLinkProvider GetConfiguredPipelineUiLinkProvider()
{
    auto uiBaseUrl = TryGetEnv(TString(FlowUiBaseUrlEnvName));
    if (!uiBaseUrl) {
        return {};
    }
    if (uiBaseUrl->empty()) {
        return [] (const std::string&, const NYPath::TYPath&) {
            return std::optional<TPipelineUiLink>();
        };
    }
    if (!IsSafeUiBaseUrl(*uiBaseUrl)) {
        YT_LOG_WARNING("Ignoring unsafe Flow UI base URL (EnvName: %v)", FlowUiBaseUrlEnvName);
        return [] (const std::string&, const NYPath::TYPath&) {
            return std::optional<TPipelineUiLink>();
        };
    }
    return [uiBaseUrl = std::string(*uiBaseUrl)] (const std::string& pipelineCluster, const NYPath::TYPath& pipelinePath) {
        return BuildPipelineUiGraphLink(uiBaseUrl, pipelineCluster, pipelinePath);
    };
}

std::optional<TPipelineUiLink> BuildPipelineUiGraphLink(
    TStringBuf uiBaseUrl,
    const std::string& pipelineCluster,
    const NYPath::TYPath& pipelinePath)
{
    if (pipelinePath.empty() || (!uiBaseUrl.empty() && !IsSafeUiBaseUrl(uiBaseUrl))) {
        return std::nullopt;
    }
    auto clusterUrl = NClient::NCache::ExtractClusterAndProxyRole(pipelineCluster).first;
    clusterUrl.SkipPrefix("https://");
    auto cluster = NNet::InferYTClusterFromClusterUrl(clusterUrl);
    if (!cluster || !IsSafePathSegment(*cluster)) {
        return std::nullopt;
    }
    while (uiBaseUrl.EndsWith('/')) {
        uiBaseUrl.Chop(1);
    }
    TString encodedPath(pipelinePath);
    Quote(encodedPath, "");
    SubstGlobal(encodedPath, "+", "%20");
    return TPipelineUiLink{
        .Href = Format("%v/%v/flows/graph?path=%v", uiBaseUrl, *cluster, encodedPath),
        .Cluster = *cluster,
    };
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
