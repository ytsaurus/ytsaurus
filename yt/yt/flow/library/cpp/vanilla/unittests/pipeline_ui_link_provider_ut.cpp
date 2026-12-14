#include <yt/yt/flow/library/cpp/vanilla/pipeline_ui_link_provider.h>
#include <yt/yt/flow/library/cpp/vanilla/spec.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/yson/string.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/ypath_client.h>

#include <library/cpp/cgiparam/cgiparam.h>

#include <util/system/env.h>

namespace NYT::NFlow {
namespace {

using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

constexpr TStringBuf SameOriginUiBaseUrl = "";

std::optional<TPipelineUiLink> GetLink(const std::string& pipelineCluster, const NYPath::TYPath& pipelinePath)
{
    return BuildPipelineUiGraphLink(SameOriginUiBaseUrl, pipelineCluster, pipelinePath);
}

auto UnsetFlowUiBaseUrlUntilScopeExit()
{
    auto initialUiBaseUrl = TryGetEnv(TString(FlowUiBaseUrlEnvName));
    UnsetEnv(TString(FlowUiBaseUrlEnvName));
    return Finally([initialUiBaseUrl] {
        if (initialUiBaseUrl) {
            SetEnv(TString(FlowUiBaseUrlEnvName), *initialUiBaseUrl);
        } else {
            UnsetEnv(TString(FlowUiBaseUrlEnvName));
        }
    });
}

TEST(TFlowUiPipelineLinkProviderTest, LinksTheOperationDescriptionOnlyInTheInternalBuildByDefault)
{
    auto restoreUiBaseUrl = UnsetFlowUiBaseUrlUntilScopeExit();
    TVanillaSpec spec;
    spec.Description = ConvertToNode(TYsonStringBuf("{custom=1}"))->AsMap();

    auto linkedSpec = WithFlowPipelineUiLink(BuildVanillaOperationSpec(spec), "https://kolmogorov.yt.yandex.net/flow_role", "//home/pipeline");

#ifdef YT_INTERNAL_FLOW
    auto expectedDescription = ConvertToNode(TYsonStringBuf(R"yson({
        custom=1;
        "Flow UI"=<_type_tag=url>{
            href="/kolmogorov/flows/graph?path=%2F%2Fhome%2Fpipeline";
            text="kolmogorov://home/pipeline";
            title="Open pipeline graph";
        };
    })yson"));
#else
    auto expectedDescription = ConvertToNode(TYsonStringBuf("{custom=1}"));
#endif
    EXPECT_TRUE(AreNodesEqual(linkedSpec->GetChildOrThrow("description"), expectedDescription))
        << ConvertToYsonString(linkedSpec->GetChildOrThrow("description"), EYsonFormat::Text).ToString();
}

TEST(TFlowUiPipelineLinkProviderTest, EncodesPathAsSingleOpaqueQueryParameter)
{
    for (const auto& [path, href] : std::vector<std::pair<TStringBuf, TStringBuf>>{
            {"//home/a + b/%/c#d?e&f=т", "/kolmogorov/flows/graph?path=%2F%2Fhome%2Fa%20%2B%20b%2F%25%2Fc%23d%3Fe%26f%3D%D1%82"},
            {"//home/\"quoted\" 'name'", "/kolmogorov/flows/graph?path=%2F%2Fhome%2F%22quoted%22%20%27name%27"},
            {"//home/x%2Fy", "/kolmogorov/flows/graph?path=%2F%2Fhome%2Fx%252Fy"},
         }) {
        auto link = GetLink("kolmogorov", TString(path));
        ASSERT_TRUE(link) << path;
        EXPECT_EQ(link->Href, href);
        EXPECT_EQ(link->Cluster, "kolmogorov");

        TStringBuf route;
        TStringBuf query;
        ASSERT_TRUE(TStringBuf(link->Href).TrySplit('?', route, query));
        EXPECT_EQ(route, "/kolmogorov/flows/graph");
        TCgiParameters parameters(query);
        EXPECT_EQ(parameters.size(), 1u);
        EXPECT_EQ(parameters.Get("path"), path);
    }
}

TEST(TFlowUiPipelineLinkProviderTest, RecognizesSupportedPipelineConnectionStrings)
{
    for (const auto* cluster : {
            "kolmogorov",
            "http://kolmogorov",
            "https://kolmogorov",
            "kolmogorov.yt.yandex.net",
            "http://kolmogorov.yt.yandex.net",
            "https://kolmogorov.yt.yandex.net",
            "kolmogorov/flow_role",
            "http://kolmogorov/flow_role",
            "https://kolmogorov/flow_role",
            "https://kolmogorov.yt.yandex.net/flow_role",
         }) {
        auto link = GetLink(cluster, "//home/pipeline");
        ASSERT_TRUE(link) << cluster;
        EXPECT_EQ(link->Href, "/kolmogorov/flows/graph?path=%2F%2Fhome%2Fpipeline") << cluster;
        EXPECT_EQ(link->Cluster, "kolmogorov") << cluster;
    }
    auto remoteLink = GetLink("remote_0", "//home/pipeline");
    ASSERT_TRUE(remoteLink);
    EXPECT_EQ(remoteLink->Href, "/remote_0/flows/graph?path=%2F%2Fhome%2Fpipeline");
    EXPECT_EQ(remoteLink->Cluster, "remote_0");
}

TEST(TFlowUiPipelineLinkProviderTest, HasNoLinkForUnrecognizedPipelineIdentity)
{
    for (const auto& [cluster, path] : std::vector<std::pair<std::string, NYPath::TYPath>>{
            {"", "//home/pipeline"},
            {"kolmogorov", ""},
            {"localhost", "//home/pipeline"},
            {"localhost:8000", "//home/pipeline"},
            {"127.0.0.1:8000", "//home/pipeline"},
            {"kolmogorov:80", "//home/pipeline"},
            {"https://example.com/flow_role", "//home/pipeline"},
            {"https://localhost:8000/flow_role", "//home/pipeline"},
            {"ftp://kolmogorov", "//home/pipeline"},
            {"kolmo gorov", "//home/pipeline"},
            {"kolmo%gorov", "//home/pipeline"},
            {"kolmo?gorov", "//home/pipeline"},
            {"kolmo#gorov", "//home/pipeline"},
         }) {
        EXPECT_FALSE(GetLink(cluster, path)) << cluster << " " << path;
    }
}

TEST(TFlowUiPipelineLinkProviderTest, DeploymentBaseUrlOverridesTheBuildDefault)
{
    auto restoreUiBaseUrl = UnsetFlowUiBaseUrlUntilScopeExit();
    auto findFlowUiEntry = [] {
        auto linkedSpec = WithFlowPipelineUiLink(BuildVanillaOperationSpec(TVanillaSpec()), "https://kolmogorov.yt.yandex.net/flow_role", "//home/pipeline");
        auto description = linkedSpec->FindChild("description");
        return description ? description->AsMap()->FindChild("Flow UI") : nullptr;
    };

    SetEnv(TString(FlowUiBaseUrlEnvName), "https://ui.example.com/yt");
    auto link = findFlowUiEntry();
    ASSERT_TRUE(link);
    EXPECT_EQ(link->AsMap()->GetChildValueOrThrow<std::string>("href"), "https://ui.example.com/yt/kolmogorov/flows/graph?path=%2F%2Fhome%2Fpipeline");

    SetEnv(TString(FlowUiBaseUrlEnvName), "");
    EXPECT_FALSE(findFlowUiEntry());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
