#include <yt/yt/flow/library/cpp/misc/testing/env_guard.h>

#include <yt/yt/flow/library/cpp/vanilla/spec.h>

#include <yt/yt/client/security_client/acl.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/yson/string.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/node.h>
#include <yt/yt/core/ytree/ypath_client.h>

namespace NYT::NFlow {
namespace {

using namespace NSecurityClient;
using namespace NTesting;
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

constexpr TStringBuf PipelineProxy = "https://example.yt.yandex.net/flow_role";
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

INodePtr BuildGeneratedLink(TStringBuf href, TStringBuf text)
{
    return ConvertToNode(TYsonString(Format("<_type_tag=url>{href=%Qv;text=%Qv;title=\"Open pipeline graph\"}", href, text)));
}

INodePtr BuildExampleLink()
{
    return BuildGeneratedLink("/example/flows/graph?path=%2F%2Fhome%2Fpipeline", "example://home/pipeline");
}

IMapNodePtr WithoutDescription(const IMapNodePtr& operationSpec)
{
    auto copy = CloneNode(operationSpec)->AsMap();
    copy->RemoveChild("description");
    return copy;
}

TEST(TFlowPipelineUiLinkTest, LinksTheOperationDescriptionWithoutConfiguration)
{
    TEnvGuard guard("YT_FLOW_UI_BASE_URL");
    TVanillaSpec spec;
    spec.Description = ConvertToNode(TYsonStringBuf("{custom=1}"))->AsMap();

    auto linkedSpec = WithFlowPipelineUiLink(BuildVanillaOperationSpec(spec), "https://kolmogorov.yt.yandex.net/flow_role", "//home/pipeline");

    auto expectedDescription = ConvertToNode(TYsonStringBuf(R"yson({
        custom=1;
        "Flow UI"=<_type_tag=url>{
            href="/kolmogorov/flows/graph?path=%2F%2Fhome%2Fpipeline";
            text="kolmogorov://home/pipeline";
            title="Open pipeline graph";
        };
    })yson"));
    EXPECT_TRUE(AreNodesEqual(linkedSpec->GetChildOrThrow("description"), expectedDescription))
        << ConvertToYsonString(linkedSpec->GetChildOrThrow("description"), EYsonFormat::Text).ToString();
}

TEST(TFlowPipelineUiLinkTest, AddsRelativeLinkEvenWithConfiguredBaseUrl)
{
    TEnvGuard guard("YT_FLOW_UI_BASE_URL", "https://ui.example.com/yt/");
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
    EXPECT_EQ(link->AsMap()->GetChildValueOrThrow<std::string>("href"), "/example/flows/graph?path=%2F%2Fhome%2Fpipeline");
    EXPECT_EQ(link->AsMap()->GetChildOrThrow("text")->GetType(), ENodeType::String);
    EXPECT_EQ(link->AsMap()->GetChildValueOrThrow<std::string>("text"), "example://home/pipeline");
    EXPECT_EQ(link->AsMap()->GetChildOrThrow("title")->GetType(), ENodeType::String);
    EXPECT_EQ(link->AsMap()->GetChildValueOrThrow<std::string>("title"), "Open pipeline graph");
    EXPECT_FALSE(linkedSpec->GetChildOrThrow("annotations")->AsMap()->FindChild("description"));
    EXPECT_FALSE(operationSpec->FindChild("description"));
}

TEST(TFlowPipelineUiLinkTest, ReplacesReservedEntryAndKeepsTheRestOfCallerDescription)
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
    expectedDescription->AddChild("Flow UI", BuildExampleLink());
    EXPECT_TRUE(AreNodesEqual(linkedSpec->GetChildOrThrow("description"), expectedDescription))
        << ConvertToYsonString(linkedSpec->GetChildOrThrow("description"), EYsonFormat::Text).ToString();
    EXPECT_TRUE(AreNodesEqual(operationSpec, operationSpecSnapshot));
    EXPECT_TRUE(AreNodesEqual(callerDescription, callerDescriptionSnapshot));
    EXPECT_FALSE(callerDescription->GetParent());
}

TEST(TFlowPipelineUiLinkTest, IsIdempotent)
{
    auto operationSpec = MakeDescribedSpec("{custom=1}");

    auto linkedOnce = WithFlowPipelineUiLink(operationSpec, std::string(PipelineProxy), "//home/pipeline");
    auto linkedTwice = WithFlowPipelineUiLink(linkedOnce, std::string(PipelineProxy), "//home/pipeline");

    EXPECT_TRUE(AreNodesEqual(linkedOnce, linkedTwice));
}

TEST(TFlowPipelineUiLinkTest, RefreshesStaleGeneratedLink)
{
    for (const auto& staleLink : {
            BuildGeneratedLink("https://ui.example.com/graph?pipeline=//home/old", "other://home/old"),
            BuildGeneratedLink("/example/flows/graph?path=%2F%2Fhome%2Fold", "example://home/old"),
         }) {
        auto operationSpec = MakeDescribedSpec("{custom=1}");
        operationSpec->GetChildOrThrow("description")->AsMap()->AddChild("Flow UI", CloneNode(staleLink));
        auto expectedDescription = ParseMap("{custom=1}");
        expectedDescription->AddChild("Flow UI", BuildExampleLink());

        auto linkedSpec = WithFlowPipelineUiLink(operationSpec, std::string(PipelineProxy), "//home/pipeline");

        EXPECT_TRUE(AreNodesEqual(linkedSpec->GetChildOrThrow("description"), expectedDescription))
            << ConvertToYsonString(staleLink, EYsonFormat::Text).ToString() << " "
            << ConvertToYsonString(linkedSpec->GetChildOrThrow("description"), EYsonFormat::Text).ToString();
    }
}

TEST(TFlowPipelineUiLinkTest, AddsGeneratedLinkBesideCallerLinkToTheSamePipeline)
{
    auto operationSpec = MakeDescribedSpec(R"yson({caller_graph=<_type_tag=url>"/example/flows/graph?path=%2F%2Fhome%2Fpipeline"})yson");
    auto expectedDescription = CloneNode(operationSpec->GetChildOrThrow("description"))->AsMap();
    expectedDescription->AddChild("Flow UI", BuildExampleLink());

    auto linkedOnce = WithFlowPipelineUiLink(operationSpec, std::string(PipelineProxy), "//home/pipeline");
    auto linkedTwice = WithFlowPipelineUiLink(linkedOnce, std::string(PipelineProxy), "//home/pipeline");

    EXPECT_TRUE(AreNodesEqual(linkedOnce->GetChildOrThrow("description"), expectedDescription))
        << ConvertToYsonString(linkedOnce->GetChildOrThrow("description"), EYsonFormat::Text).ToString();
    EXPECT_TRUE(AreNodesEqual(linkedTwice, linkedOnce));
}

TEST(TFlowPipelineUiLinkTest, ChangesNothingButTheDescription)
{
    auto operationSpec = BuildVanillaOperationSpec(MakeTypicalSpec());
    operationSpec->AddChild("secure_vault", ParseMap("{YT_TOKEN=token}"));

    auto linkedSpec = WithFlowPipelineUiLink(operationSpec, std::string(PipelineProxy), "//home/pipeline");

    EXPECT_TRUE(AreNodesEqual(linkedSpec->GetChildOrThrow("description")->AsMap()->GetChildOrThrow("Flow UI"), BuildExampleLink()));
    EXPECT_TRUE(AreNodesEqual(WithoutDescription(linkedSpec), operationSpec));
}

TEST(TFlowPipelineUiLinkTest, OmitsLinkForUnknownCluster)
{
    auto operationSpec = BuildVanillaOperationSpec(MakeTypicalSpec());

    auto linkedSpec = WithFlowPipelineUiLink(operationSpec, std::string(UnrecognizedProxy), "//home/pipeline");

    EXPECT_FALSE(linkedSpec->FindChild("description"));
    EXPECT_TRUE(AreNodesEqual(linkedSpec, operationSpec));
}

TEST(TFlowPipelineUiLinkTest, DropsReservedEntryForUnknownCluster)
{
    for (const auto& reservedEntry : {
            BuildGeneratedLink("/example/flows/graph?path=%2F%2Fhome%2Fold", "example://home/old"),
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

class TFlowPipelineUiLinkUnsupportedDescriptionTest
    : public ::testing::TestWithParam<const char*>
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

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
