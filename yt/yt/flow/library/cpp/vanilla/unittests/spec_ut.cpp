#include <yt/yt/flow/library/cpp/vanilla/pipeline_ui_link_provider.h>
#include <yt/yt/flow/library/cpp/vanilla/spec.h>

#include <yt/yt/client/security_client/acl.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/yson/string.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/node.h>
#include <yt/yt/core/ytree/ypath_client.h>

#include <util/system/env.h>

namespace NYT::NFlow {
namespace {

using namespace NSecurityClient;
using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

TVanillaSpec MakeSpec(TVanillaTaskSpec task)
{
    TVanillaSpec spec;
    task.Name = "worker";
    spec.Tasks.push_back(std::move(task));
    return spec;
}

IMapNodePtr GetTask(const IMapNodePtr& spec)
{
    return spec->GetChildOrThrow("tasks")->AsMap()->GetChildOrThrow("worker")->AsMap();
}

////////////////////////////////////////////////////////////////////////////////

TEST(TVanillaSpecTest, EmitsDockerImage)
{
    TVanillaTaskSpec task;
    task.DockerImage = "registry.example.com/image:tag";

    auto operationSpec = BuildVanillaOperationSpec(MakeSpec(std::move(task)));

    EXPECT_EQ(
        "registry.example.com/image:tag",
        GetTask(operationSpec)->GetChildOrThrow("docker_image")->GetValue<std::string>());
    // A docker image is the counterpart of layers, so it must not pin the operation to porto nodes
    // the way UsePorto does.
    EXPECT_FALSE(operationSpec->FindChild("scheduling_tag_filter"));
}

TEST(TVanillaSpecTest, OmitsDockerImageWhenUnset)
{
    auto operationSpec = BuildVanillaOperationSpec(MakeSpec(TVanillaTaskSpec()));

    EXPECT_FALSE(GetTask(operationSpec)->FindChild("docker_image"));
}

TEST(TVanillaSpecTest, EnablesRpcProxyInJobProxy)
{
    TVanillaTaskSpec task;
    task.EnableRpcProxyInJobProxy = true;

    auto operationSpec = BuildVanillaOperationSpec(MakeSpec(std::move(task)));
    auto worker = GetTask(operationSpec);

    EXPECT_TRUE(worker->GetChildOrThrow("enable_rpc_proxy_in_job_proxy")->AsBoolean()->GetValue());
}

////////////////////////////////////////////////////////////////////////////////

TSerializableAccessControlList ParseAcl(TStringBuf yson)
{
    return ConvertTo<TSerializableAccessControlList>(TYsonStringBuf(yson));
}

TEST(TValidateVanillaOperationAclTest, AcceptsOperationPermissions)
{
    ValidateVanillaOperationAcl(ParseAcl(R"([
        {action=allow;subjects=[readers];permissions=[read]};
        {action=allow;subjects=[operators];permissions=[read;manage]};
        {action=allow;subjects=[admins];permissions=[administer]};
        {action=deny;subjects=[blocked];permissions=[read];subject_tag_filter="untrusted"};
    ])"));
    ValidateVanillaOperationAcl({});
}

TEST(TValidateVanillaOperationAclTest, RejectsNonOperationPermissions)
{
    EXPECT_THROW_WITH_SUBSTRING(
        ValidateVanillaOperationAcl(ParseAcl(R"([{action=allow;subjects=[writers];permissions=[read;write]}])")),
        "Only \"read\", \"manage\" and \"administer\" permissions");
}

TEST(TValidateVanillaOperationAclTest, RejectsUndefinedAction)
{
    TSerializableAccessControlList acl;
    acl.Entries.emplace_back(ESecurityAction::Undefined, std::vector<std::string>{"alice"}, EPermissionSet(EPermission::Read));

    EXPECT_THROW_WITH_SUBSTRING(ValidateVanillaOperationAcl(acl), "action");
}

////////////////////////////////////////////////////////////////////////////////

TEST(TVanillaSpecTest, OmitsAclWhenAbsent)
{
    auto operationSpec = BuildVanillaOperationSpec(TVanillaSpec());

    EXPECT_FALSE(operationSpec->FindChild("acl"));
}

TEST(TVanillaSpecTest, EmitsPresentEmptyAcl)
{
    TVanillaSpec spec;
    spec.Acl.emplace();

    auto operationSpec = BuildVanillaOperationSpec(spec);

    ASSERT_TRUE(operationSpec->FindChild("acl"));
    EXPECT_TRUE(ConvertTo<TSerializableAccessControlList>(operationSpec->GetChildOrThrow("acl")).Entries.empty());
}

TEST(TVanillaSpecTest, EmitsExplicitOperationPermissions)
{
    auto explicitAcl = ParseAcl(R"([
        {action=allow;subjects=[readers];permissions=[read]};
        {action=allow;subjects=[operators];permissions=[read;manage]};
        {action=allow;subjects=[admins];permissions=[administer]};
        {action=deny;subjects=[blocked];permissions=[read]};
    ])");
    TVanillaSpec spec;
    spec.Acl = explicitAcl;

    auto operationSpec = BuildVanillaOperationSpec(spec);

    EXPECT_EQ(ConvertTo<TSerializableAccessControlList>(operationSpec->GetChildOrThrow("acl")), explicitAcl);
}

TEST(TVanillaSpecTest, RejectsInvalidAcl)
{
    TVanillaSpec spec;
    spec.Acl = ParseAcl(R"([{action=allow;subjects=[writers];permissions=[write]}])");

    EXPECT_THROW_WITH_SUBSTRING(BuildVanillaOperationSpec(spec), "permissions are allowed in operation ACL");

    spec.Acl->Entries[0] = TSerializableAccessControlEntry(
        ESecurityAction::Undefined,
        std::vector<std::string>{"alice"},
        EPermissionSet(EPermission::Read));
    EXPECT_THROW_WITH_SUBSTRING(BuildVanillaOperationSpec(spec), "action");
}

TEST(TVanillaSpecTest, NeverEmitsAcoOrDefaultAccessControls)
{
    TVanillaSpec spec;
    spec.Acl = ParseAcl(R"([{action=allow;subjects=[readers];permissions=[read]}])");

    for (const auto& specWithAcl : {BuildVanillaOperationSpec(spec), BuildVanillaOperationSpec(TVanillaSpec())}) {
        EXPECT_FALSE(specWithAcl->FindChild("aco_name"));
        EXPECT_FALSE(specWithAcl->FindChild("owners"));
        EXPECT_FALSE(specWithAcl->FindChild("add_authenticated_user_to_acl"));
    }
}

////////////////////////////////////////////////////////////////////////////////

constexpr TStringBuf PipelineProxy = "flow-proxy.example.com:8080";
constexpr TStringBuf UnrecognizedProxy = "localhost:8000";

IMapNodePtr ParseMap(TStringBuf yson)
{
    return ConvertToNode(TYsonStringBuf(yson))->AsMap();
}

IMapNodePtr MakeDescribedSpec(TStringBuf descriptionYson)
{
    TVanillaSpec spec;
    spec.Description = ParseMap(descriptionYson);
    return BuildVanillaOperationSpec(spec);
}

TVanillaSpec MakeTypicalSpec()
{
    TVanillaTaskSpec task;
    task.JobCount = 2;
    task.Command = "./flow_server";
    task.Files.push_back({.FileName = "flow_server", .CypressPath = "//cache/binary", .Executable = true});
    task.Environment["YT_PROXY_URL_ALIASING_CONFIG"] = "{}";
    auto spec = MakeSpec(std::move(task));
    spec.Pool = "flow";
    spec.Alias = "*flow-pipeline";
    spec.Title = "Pipeline title";
    spec.SolomonResolverTag = "flow_tag";
    spec.MonitoringPort = 10081;
    spec.SecretEnv = {"YT_MY_SECRET"};
    spec.Acl = ParseAcl(R"([{action=allow;subjects=[readers];permissions=[read]}])");
    return spec;
}

std::optional<TPipelineUiLink> GetExamplePipelineUiLink(const std::string& pipelineCluster, const NYPath::TYPath& pipelinePath)
{
    if (pipelineCluster != PipelineProxy) {
        return std::nullopt;
    }
    return TPipelineUiLink{
        .Href = "https://ui.example.com/graph?pipeline=" + pipelinePath,
        .Cluster = "example",
    };
}

INodePtr BuildGeneratedLink(TStringBuf href, TStringBuf text)
{
    return ConvertToNode(TYsonString(Format("<_type_tag=url>{href=%Qv;text=%Qv;title=\"Open pipeline graph\"}", href, text)));
}

INodePtr BuildExampleLink(TStringBuf pipelinePath)
{
    return BuildGeneratedLink(
        Format("https://ui.example.com/graph?pipeline=%v", pipelinePath),
        Format("example:%v", pipelinePath));
}

IMapNodePtr WithoutDescription(const IMapNodePtr& operationSpec)
{
    auto copy = CloneNode(operationSpec)->AsMap();
    copy->RemoveChild("description");
    return copy;
}

class TFlowPipelineUiLinkTest
    : public ::testing::Test
{
protected:
    void SetUp() override
    {
        SetPipelineUiLinkProvider(GetExamplePipelineUiLink);
    }

    void TearDown() override
    {
        SetPipelineUiLinkProvider(InstalledProvider_);
    }

private:
    const TPipelineUiLinkProvider InstalledProvider_ = GetPipelineUiLinkProvider();
};

TEST_F(TFlowPipelineUiLinkTest, AddsLabeledGraphLinkToDescription)
{
    auto operationSpec = BuildVanillaOperationSpec(MakeTypicalSpec());

    auto linkedSpec = WithFlowPipelineUiLink(operationSpec, std::string(PipelineProxy), "//home/pipeline");

    auto description = linkedSpec->GetChildOrThrow("description")->AsMap();
    EXPECT_EQ(description->GetKeys(), std::vector<std::string>{"Flow UI"});
    auto link = description->GetChildOrThrow("Flow UI");
    EXPECT_EQ(link->Attributes().ListKeys(), std::vector<std::string>{"_type_tag"});
    EXPECT_EQ(link->Attributes().Get<std::string>("_type_tag"), "url");
    ASSERT_EQ(link->GetType(), ENodeType::Map);
    EXPECT_EQ(link->AsMap()->GetChildCount(), 3);
    EXPECT_EQ(link->AsMap()->GetChildOrThrow("href")->GetType(), ENodeType::String);
    EXPECT_EQ(link->AsMap()->GetChildValueOrThrow<std::string>("href"), "https://ui.example.com/graph?pipeline=//home/pipeline");
    EXPECT_EQ(link->AsMap()->GetChildOrThrow("text")->GetType(), ENodeType::String);
    EXPECT_EQ(link->AsMap()->GetChildValueOrThrow<std::string>("text"), "example://home/pipeline");
    EXPECT_EQ(link->AsMap()->GetChildOrThrow("title")->GetType(), ENodeType::String);
    EXPECT_EQ(link->AsMap()->GetChildValueOrThrow<std::string>("title"), "Open pipeline graph");
    EXPECT_FALSE(linkedSpec->GetChildOrThrow("annotations")->AsMap()->FindChild("description"));
    EXPECT_FALSE(operationSpec->FindChild("description"));
}

TEST_F(TFlowPipelineUiLinkTest, PassesTheOriginalPipelineIdentityToTheProvider)
{
    std::vector<std::pair<std::string, NYPath::TYPath>> requests;
    SetPipelineUiLinkProvider([&] (const std::string& pipelineCluster, const NYPath::TYPath& pipelinePath) {
        requests.emplace_back(pipelineCluster, pipelinePath);
        return GetExamplePipelineUiLink(std::string(PipelineProxy), pipelinePath);
    });

    auto linkedSpec = WithFlowPipelineUiLink(BuildVanillaOperationSpec(TVanillaSpec()), "https://proxy.example.com/flow_role", "//home/a b");

    EXPECT_EQ(requests, (std::vector<std::pair<std::string, NYPath::TYPath>>{{"https://proxy.example.com/flow_role", "//home/a b"}}));
    EXPECT_TRUE(AreNodesEqual(linkedSpec->GetChildOrThrow("description")->AsMap()->GetChildOrThrow("Flow UI"), BuildExampleLink("//home/a b")));
}

TEST_F(TFlowPipelineUiLinkTest, ReplacesReservedEntryAndKeepsTheRestOfCallerDescription)
{
    auto callerDescription = ParseMap(R"yson(<owner="caller">{
        flow_ui="kept";
        "Flow UI details"="kept";
        "Flow UI (2)"="kept";
        nested={values=[1;2];tagged=<color=red>"z"};
        "Flow UI"="caller";
    })yson");
    auto callerDescriptionSnapshot = CloneNode(callerDescription);
    TVanillaSpec spec;
    spec.Description = callerDescription;
    auto operationSpec = BuildVanillaOperationSpec(spec);
    auto operationSpecSnapshot = CloneNode(operationSpec);

    auto linkedSpec = WithFlowPipelineUiLink(operationSpec, std::string(PipelineProxy), "//home/pipeline");

    auto expectedDescription = CloneNode(callerDescription)->AsMap();
    expectedDescription->RemoveChild("Flow UI");
    expectedDescription->AddChild("Flow UI", BuildExampleLink("//home/pipeline"));
    EXPECT_TRUE(AreNodesEqual(linkedSpec->GetChildOrThrow("description"), expectedDescription))
        << ConvertToYsonString(linkedSpec->GetChildOrThrow("description"), EYsonFormat::Text).ToString();
    EXPECT_TRUE(AreNodesEqual(operationSpec, operationSpecSnapshot));
    EXPECT_TRUE(AreNodesEqual(callerDescription, callerDescriptionSnapshot));
    EXPECT_FALSE(callerDescription->GetParent());
}

TEST_F(TFlowPipelineUiLinkTest, IsIdempotent)
{
    auto operationSpec = MakeDescribedSpec("{custom=1}");

    auto linkedOnce = WithFlowPipelineUiLink(operationSpec, std::string(PipelineProxy), "//home/pipeline");
    auto linkedTwice = WithFlowPipelineUiLink(linkedOnce, std::string(PipelineProxy), "//home/pipeline");

    EXPECT_TRUE(AreNodesEqual(linkedOnce, linkedTwice));
}

TEST_F(TFlowPipelineUiLinkTest, RefreshesStaleGeneratedLink)
{
    for (const auto& staleLink : {
            BuildGeneratedLink("https://ui.example.com/graph?pipeline=//home/old", "other://home/old"),
            BuildExampleLink("//home/old"),
         }) {
        auto operationSpec = MakeDescribedSpec("{custom=1}");
        operationSpec->GetChildOrThrow("description")->AsMap()->AddChild("Flow UI", CloneNode(staleLink));
        auto expectedDescription = ParseMap("{custom=1}");
        expectedDescription->AddChild("Flow UI", BuildExampleLink("//home/pipeline"));

        auto linkedSpec = WithFlowPipelineUiLink(operationSpec, std::string(PipelineProxy), "//home/pipeline");

        EXPECT_TRUE(AreNodesEqual(linkedSpec->GetChildOrThrow("description"), expectedDescription))
            << ConvertToYsonString(staleLink, EYsonFormat::Text).ToString() << " "
            << ConvertToYsonString(linkedSpec->GetChildOrThrow("description"), EYsonFormat::Text).ToString();
    }
}

TEST_F(TFlowPipelineUiLinkTest, AddsGeneratedLinkBesideCallerLinkToTheSamePipeline)
{
    auto operationSpec = MakeDescribedSpec(R"yson({caller_graph=<_type_tag=url>"https://ui.example.com/graph?pipeline=//home/pipeline"})yson");
    auto expectedDescription = CloneNode(operationSpec->GetChildOrThrow("description"))->AsMap();
    expectedDescription->AddChild("Flow UI", BuildExampleLink("//home/pipeline"));

    auto linkedOnce = WithFlowPipelineUiLink(operationSpec, std::string(PipelineProxy), "//home/pipeline");
    auto linkedTwice = WithFlowPipelineUiLink(linkedOnce, std::string(PipelineProxy), "//home/pipeline");

    EXPECT_TRUE(AreNodesEqual(linkedOnce->GetChildOrThrow("description"), expectedDescription))
        << ConvertToYsonString(linkedOnce->GetChildOrThrow("description"), EYsonFormat::Text).ToString();
    EXPECT_TRUE(AreNodesEqual(linkedTwice, linkedOnce));
}

TEST_F(TFlowPipelineUiLinkTest, ChangesNothingButTheDescription)
{
    auto operationSpec = BuildVanillaOperationSpec(MakeTypicalSpec());
    operationSpec->AddChild("secure_vault", ParseMap("{YT_TOKEN=token}"));

    auto linkedSpec = WithFlowPipelineUiLink(operationSpec, std::string(PipelineProxy), "//home/pipeline");

    EXPECT_TRUE(AreNodesEqual(linkedSpec->GetChildOrThrow("description")->AsMap()->GetChildOrThrow("Flow UI"), BuildExampleLink("//home/pipeline")));
    EXPECT_TRUE(AreNodesEqual(WithoutDescription(linkedSpec), operationSpec));
}

TEST_F(TFlowPipelineUiLinkTest, OmitsLinkWhenTheProviderHasNone)
{
    auto operationSpec = BuildVanillaOperationSpec(MakeTypicalSpec());

    auto linkedSpec = WithFlowPipelineUiLink(operationSpec, std::string(UnrecognizedProxy), "//home/pipeline");

    EXPECT_FALSE(linkedSpec->FindChild("description"));
    EXPECT_TRUE(AreNodesEqual(linkedSpec, operationSpec));
}

TEST_F(TFlowPipelineUiLinkTest, DropsReservedEntryWhenTheProviderHasNoLink)
{
    for (const auto& reservedEntry : {
            BuildExampleLink("//home/old"),
            ConvertToNode("caller"),
         }) {
        auto operationSpec = MakeDescribedSpec(R"yson({custom=1;"Flow UI (2)"=kept})yson");
        operationSpec->GetChildOrThrow("description")->AsMap()->AddChild("Flow UI", CloneNode(reservedEntry));
        auto operationSpecSnapshot = CloneNode(operationSpec);

        auto linkedSpec = WithFlowPipelineUiLink(operationSpec, std::string(UnrecognizedProxy), "//home/pipeline");

        EXPECT_TRUE(AreNodesEqual(linkedSpec->GetChildOrThrow("description"), ParseMap(R"yson({custom=1;"Flow UI (2)"=kept})yson")))
            << ConvertToYsonString(reservedEntry, EYsonFormat::Text).ToString();
        EXPECT_TRUE(AreNodesEqual(WithoutDescription(linkedSpec), WithoutDescription(operationSpec)));
        EXPECT_TRUE(AreNodesEqual(operationSpec, operationSpecSnapshot));
    }
}

TEST_F(TFlowPipelineUiLinkTest, LeavesSpecUntouchedWhenTheProviderThrows)
{
    SetPipelineUiLinkProvider([] (const std::string&, const NYPath::TYPath&) -> std::optional<TPipelineUiLink> {
        THROW_ERROR_EXCEPTION("Provider failure");
    });
    auto operationSpec = MakeDescribedSpec(R"yson({custom=1;"Flow UI"="caller"})yson");
    auto operationSpecSnapshot = CloneNode(operationSpec);

    auto linkedSpec = WithFlowPipelineUiLink(operationSpec, std::string(PipelineProxy), "//home/pipeline");

    EXPECT_TRUE(AreNodesEqual(linkedSpec, operationSpecSnapshot));
}

TEST_F(TFlowPipelineUiLinkTest, LeavesSpecUntouchedWithoutProvider)
{
    SetPipelineUiLinkProvider({});
    for (const auto& operationSpec : {
            BuildVanillaOperationSpec(MakeTypicalSpec()),
            MakeDescribedSpec(R"yson({custom=1;"Flow UI"="caller"})yson"),
         }) {
        auto operationSpecSnapshot = CloneNode(operationSpec);

        auto linkedSpec = WithFlowPipelineUiLink(operationSpec, std::string(PipelineProxy), "//home/pipeline");

        EXPECT_TRUE(AreNodesEqual(linkedSpec, operationSpecSnapshot));
    }
}

TEST_F(TFlowPipelineUiLinkTest, KeepsTheStateOfTheInstalledProviderAcrossCalls)
{
    SetPipelineUiLinkProvider([callCount = 0] (const std::string&, const NYPath::TYPath&) mutable {
        ++callCount;
        return std::optional(TPipelineUiLink{
            .Href = "https://ui.example.com/call/" + std::to_string(callCount),
            .Cluster = "example",
        });
    });
    auto operationSpec = BuildVanillaOperationSpec(MakeTypicalSpec());
    auto operationSpecSnapshot = CloneNode(operationSpec);
    auto getHref = [] (const IMapNodePtr& linkedSpec) {
        return GetNodeByYPath(linkedSpec, "/description/Flow UI/href")->GetValue<std::string>();
    };

    auto firstLinkedSpec = WithFlowPipelineUiLink(operationSpec, std::string(PipelineProxy), "//home/pipeline");
    auto secondLinkedSpec = WithFlowPipelineUiLink(operationSpec, std::string(PipelineProxy), "//home/pipeline");

    EXPECT_EQ(getHref(firstLinkedSpec), "https://ui.example.com/call/1");
    EXPECT_EQ(getHref(secondLinkedSpec), "https://ui.example.com/call/2");
    EXPECT_TRUE(AreNodesEqual(operationSpec, operationSpecSnapshot));
}

class TFlowPipelineUiLinkUnsupportedDescriptionTest
    : public TFlowPipelineUiLinkTest
    , public ::testing::WithParamInterface<const char*>
{ };

TEST_P(TFlowPipelineUiLinkUnsupportedDescriptionTest, LeavesSpecUntouched)
{
    auto operationSpec = BuildVanillaOperationSpec(MakeTypicalSpec());
    operationSpec->AddChild("description", ConvertToNode(TYsonStringBuf(GetParam())));
    auto operationSpecSnapshot = CloneNode(operationSpec);

    auto linkedSpec = WithFlowPipelineUiLink(operationSpec, std::string(PipelineProxy), "//home/pipeline");

    EXPECT_TRUE(AreNodesEqual(linkedSpec, operationSpecSnapshot));
    EXPECT_TRUE(AreNodesEqual(operationSpec, operationSpecSnapshot));
}

INSTANTIATE_TEST_SUITE_P(
    UnsupportedShapes,
    TFlowPipelineUiLinkUnsupportedDescriptionTest,
    ::testing::Values(
        "\"text\"",
        "[1;2]",
        "#",
        "42",
        "<_type_tag=url>{href=\"https://example.com\";text=\"Docs\"}"));

class TFlowUiBaseUrlTest
    : public TFlowPipelineUiLinkTest
{
protected:
    void SetUp() override
    {
        TFlowPipelineUiLinkTest::SetUp();
        UnsetEnv(TString(FlowUiBaseUrlEnvName));
    }

    void TearDown() override
    {
        if (InitialUiBaseUrl_) {
            SetEnv(TString(FlowUiBaseUrlEnvName), *InitialUiBaseUrl_);
        } else {
            UnsetEnv(TString(FlowUiBaseUrlEnvName));
        }
        TFlowPipelineUiLinkTest::TearDown();
    }

    static void SetUiBaseUrl(TStringBuf uiBaseUrl)
    {
        SetEnv(TString(FlowUiBaseUrlEnvName), TString(uiBaseUrl));
    }

    static INodePtr FindFlowUiEntry(const IMapNodePtr& operationSpec)
    {
        auto description = operationSpec->FindChild("description");
        return description ? description->AsMap()->FindChild("Flow UI") : nullptr;
    }

private:
    const TMaybe<TString> InitialUiBaseUrl_ = TryGetEnv(TString(FlowUiBaseUrlEnvName));
};

TEST_F(TFlowUiBaseUrlTest, OverridesTheInstalledProvider)
{
    for (const auto& [uiBaseUrl, hrefPrefix] : std::vector<std::pair<TStringBuf, TStringBuf>>{
            {"https://ui.example.com", "https://ui.example.com"},
            {"https://ui.example.com/", "https://ui.example.com"},
            {"HTTPS://ui.example.com:8443/yt/ui/", "HTTPS://ui.example.com:8443/yt/ui"},
            {"http://10.0.0.1/yt", "http://10.0.0.1/yt"},
            {"/yt-ui", "/yt-ui"},
            {"/", ""},
         }) {
        SetUiBaseUrl(uiBaseUrl);
        auto operationSpec = MakeDescribedSpec("{custom=1}");
        auto expectedDescription = ParseMap("{custom=1}");
        expectedDescription->AddChild("Flow UI", BuildGeneratedLink(Format("%v/remote_0/flows/graph?path=%%2F%%2Fhome%%2Fa%%20b", hrefPrefix), "remote_0://home/a b"));

        auto linkedSpec = WithFlowPipelineUiLink(operationSpec, "remote_0", "//home/a b");

        EXPECT_TRUE(AreNodesEqual(linkedSpec->GetChildOrThrow("description"), expectedDescription))
            << uiBaseUrl << " " << ConvertToYsonString(linkedSpec->GetChildOrThrow("description"), EYsonFormat::Text).ToString();
    }
}

TEST_F(TFlowUiBaseUrlTest, LinksWithoutAnInstalledProvider)
{
    SetPipelineUiLinkProvider({});
    SetUiBaseUrl("https://ui.example.com");

    auto linkedSpec = WithFlowPipelineUiLink(BuildVanillaOperationSpec(TVanillaSpec()), "https://kolmogorov.yt.yandex.net/flow_role", "//home/pipeline");

    EXPECT_TRUE(AreNodesEqual(
        FindFlowUiEntry(linkedSpec),
        BuildGeneratedLink("https://ui.example.com/kolmogorov/flows/graph?path=%2F%2Fhome%2Fpipeline", "kolmogorov://home/pipeline")));
}

TEST_F(TFlowUiBaseUrlTest, EmptyValueDisablesTheLinkAndDropsOnlyTheReservedEntry)
{
    SetUiBaseUrl("");
    auto operationSpec = MakeDescribedSpec(R"yson({custom=1;"Flow UI (2)"=kept;"Flow UI"="caller"})yson");

    auto linkedSpec = WithFlowPipelineUiLink(operationSpec, std::string(PipelineProxy), "//home/pipeline");

    EXPECT_TRUE(AreNodesEqual(linkedSpec->GetChildOrThrow("description"), ParseMap(R"yson({custom=1;"Flow UI (2)"=kept})yson")))
        << ConvertToYsonString(linkedSpec->GetChildOrThrow("description"), EYsonFormat::Text).ToString();
    auto undescribedSpec = BuildVanillaOperationSpec(MakeTypicalSpec());
    EXPECT_TRUE(AreNodesEqual(WithFlowPipelineUiLink(undescribedSpec, std::string(PipelineProxy), "//home/pipeline"), undescribedSpec));
}

TEST_F(TFlowUiBaseUrlTest, UnsafeValueDisablesTheLink)
{
    for (const auto* uiBaseUrl : {
            "ui.example.com",
            "//ui.example.com",
            "ftp://ui.example.com",
            "javascript:alert(1)",
            "https://",
            "https://user:password@ui.example.com",
            "https://ui.example.com/?tab=flows",
            "https://ui.example.com/#flows",
            "https://ui.example.com\\yt",
            "/yt\\ui",
            "https://ui.example.com/y t",
            "https://ui.example.com/yt\n",
            "https://ui.example.com:port",
            "/yt\x7f",
            "/yt\xd1\x82",
         }) {
        SetUiBaseUrl(uiBaseUrl);
        auto operationSpec = MakeDescribedSpec(R"yson({custom=1;"Flow UI"="caller"})yson");

        auto linkedSpec = WithFlowPipelineUiLink(operationSpec, "remote_0", "//home/pipeline");

        EXPECT_TRUE(AreNodesEqual(linkedSpec->GetChildOrThrow("description"), ParseMap("{custom=1}")))
            << uiBaseUrl << " " << ConvertToYsonString(linkedSpec->GetChildOrThrow("description"), EYsonFormat::Text).ToString();
    }
}

TEST_F(TFlowUiBaseUrlTest, HasNoLinkForUnrecognizedPipelineIdentity)
{
    SetUiBaseUrl("https://ui.example.com");
    for (const auto& [cluster, path] : std::vector<std::pair<std::string, NYPath::TYPath>>{
            {"", "//home/pipeline"},
            {"remote_0", ""},
            {std::string(UnrecognizedProxy), "//home/pipeline"},
            {"https://example.com/flow_role", "//home/pipeline"},
            {"kolmo gorov", "//home/pipeline"},
            {"kolmo%gorov", "//home/pipeline"},
         }) {
        auto linkedSpec = WithFlowPipelineUiLink(BuildVanillaOperationSpec(MakeTypicalSpec()), cluster, path);

        EXPECT_FALSE(FindFlowUiEntry(linkedSpec)) << cluster << " " << path;
    }
}

} // namespace
} // namespace NYT::NFlow
