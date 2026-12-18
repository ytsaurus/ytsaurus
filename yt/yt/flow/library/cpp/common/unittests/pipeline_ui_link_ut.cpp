#include <yt/yt/flow/library/cpp/common/internal_urls.h>
#include <yt/yt/flow/library/cpp/common/pipeline_ui_link.h>

#include <yt/yt/flow/library/cpp/misc/testing/env_guard.h>

#include <yt/yt/core/test_framework/framework.h>

#include <library/cpp/cgiparam/cgiparam.h>

#include <library/cpp/yt/string/format.h>

namespace NYT::NFlow {
namespace {

using namespace NTesting;

////////////////////////////////////////////////////////////////////////////////

TEST(TPipelineUiLinkTest, EncodesPathAsSingleOpaqueQueryParameter)
{
    for (const auto& [path, href] : std::vector<std::pair<TStringBuf, TStringBuf>>{
            {"//home/a + b/%/c#d?e&f=т", "/kolmogorov/flows/graph?path=%2F%2Fhome%2Fa%20%2B%20b%2F%25%2Fc%23d%3Fe%26f%3D%D1%82"},
            {"//home/\"quoted\" 'name'", "/kolmogorov/flows/graph?path=%2F%2Fhome%2F%22quoted%22%20%27name%27"},
            {"//home/x%2Fy", "/kolmogorov/flows/graph?path=%2F%2Fhome%2Fx%252Fy"},
         }) {
        auto link = BuildPipelineUiGraphLink("kolmogorov", TString(path));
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

TEST(TPipelineUiLinkTest, RecognizesSupportedPipelineConnectionStrings)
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
        auto link = BuildPipelineUiGraphLink(cluster, "//home/pipeline");
        ASSERT_TRUE(link) << cluster;
        EXPECT_EQ(link->Href, "/kolmogorov/flows/graph?path=%2F%2Fhome%2Fpipeline") << cluster;
        EXPECT_EQ(link->Cluster, "kolmogorov") << cluster;
    }
    auto remoteLink = BuildPipelineUiGraphLink("remote_0", "//home/pipeline");
    ASSERT_TRUE(remoteLink);
    EXPECT_EQ(remoteLink->Href, "/remote_0/flows/graph?path=%2F%2Fhome%2Fpipeline");
    EXPECT_EQ(remoteLink->Cluster, "remote_0");
}

TEST(TPipelineUiLinkTest, HasNoLinkForUnrecognizedPipelineIdentity)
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
        EXPECT_FALSE(BuildPipelineUiGraphLink(cluster, path)) << cluster << " " << path;
    }
}

TEST(TPipelineUiLinkTest, BuildsAbsoluteUrlWithoutRewritingTheRoute)
{
    TEnvGuard guard("YT_FLOW_UI_BASE_URL", "https://ignored.example.com");
    const TPipelineUiLink link{
        .Href = "/remote_0/flows/graph?path=%2F%2Fhome%2Fa%20b&flow_core_target=v1%2B2#graph",
        .Cluster = "remote_0",
    };
    for (const auto& [base, prefix] : std::vector<std::pair<TStringBuf, TStringBuf>>{
            {"https://ui.example.com", "https://ui.example.com"},
            {"https://ui.example.com/", "https://ui.example.com"},
            {"https://ui.example.com/yt///", "https://ui.example.com/yt"},
            {"HTTPS://ui.example.com:8443/yt/ui/", "HTTPS://ui.example.com:8443/yt/ui"},
            {"http://10.0.0.1/yt", "http://10.0.0.1/yt"},
         }) {
        auto url = BuildAbsoluteFlowUiUrl(link, base);
        ASSERT_TRUE(url) << base;
        EXPECT_EQ(*url, Format("%v%v", prefix, link.Href));
    }
}

TEST(TPipelineUiLinkTest, UsesConfiguredBaseOnlyForAbsoluteUrls)
{
    TEnvGuard guard("YT_FLOW_UI_BASE_URL", "https://ui.example.com/yt/");
    auto link = BuildPipelineUiGraphLink("remote_0", "//home/pipeline");
    ASSERT_TRUE(link);
    EXPECT_EQ(link->Href, "/remote_0/flows/graph?path=%2F%2Fhome%2Fpipeline");

    auto url = BuildAbsoluteFlowUiUrl(*link);
    ASSERT_TRUE(url);
    EXPECT_EQ(*url, "https://ui.example.com/yt/remote_0/flows/graph?path=%2F%2Fhome%2Fpipeline");
}

TEST(TPipelineUiLinkTest, UsesBuildDefaultWhenBaseIsUnset)
{
    TEnvGuard guard("YT_FLOW_UI_BASE_URL");
    auto link = BuildPipelineUiGraphLink("primary", "//home/pipeline");
    ASSERT_TRUE(link);
    auto url = BuildAbsoluteFlowUiUrl(*link);
#ifdef YT_INTERNAL_FLOW
    ASSERT_TRUE(url);
    EXPECT_EQ(*url, Format("%v%v", NInternalUrls::YtUrlPrefix, TStringBuf(link->Href).SubStr(1)));
#else
    EXPECT_FALSE(url);
#endif
}

TEST(TPipelineUiLinkTest, RejectsInvalidUiBaseUrls)
{
    auto link = BuildPipelineUiGraphLink("primary", "//home/pipeline");
    ASSERT_TRUE(link);
    TEnvGuard configuredBase("YT_FLOW_UI_BASE_URL", "https://ui.example.com");
    for (const auto* base : {
            "",
            "/yt-ui",
            "ui.example.com",
            "//ui.example.com",
            "ftp://ui.example.com",
            "javascript:alert(1)",
            "https://",
            "https://user:password@ui.example.com",
            "https://ui.example.com/?tab=flows",
            "https://ui.example.com/#flows",
            "https://ui.example.com\\yt",
            "https://ui.example.com/y t",
            "https://ui.example.com/yt\n",
            "https://ui.example.com:port",
            "https://ui.example.com/\x7f",
            "https://ui.example.com/\xd1\x82",
         }) {
        EXPECT_FALSE(BuildAbsoluteFlowUiUrl(*link, base)) << base;
        TEnvGuard invalidBase("YT_FLOW_UI_BASE_URL", base);
        EXPECT_FALSE(BuildAbsoluteFlowUiUrl(*link)) << base;
    }
}

TEST(TPipelineUiLinkTest, RequiresARootRelativeLink)
{
    for (const auto* link : {
            "",
            "primary/flows/graph",
            "//other.example.com/graph",
            "https://other.example.com/graph",
         }) {
        TPipelineUiLink invalidLink{.Href = link, .Cluster = "primary"};
        EXPECT_FALSE(BuildAbsoluteFlowUiUrl(invalidLink, "https://ui.example.com")) << link;
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
