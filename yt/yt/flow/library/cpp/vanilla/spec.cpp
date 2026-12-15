#include "spec.h"

#include "pipeline_ui_link_provider.h"

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/ephemeral_node_factory.h>
#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/ypath_client.h>

#include <yt/yt/core/yson/string.h>

#include <yt/yt/library/auth/auth.h>

#include <util/string/cast.h>
#include <util/system/env.h>

namespace NYT::NFlow {

using namespace NSecurityClient;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

static const NLogging::TLogger Logger("FlowVanillaSpec");

void ValidateVanillaOperationAcl(const TSerializableAccessControlList& acl)
{
    constexpr auto OperationPermissions = EPermission::Read | EPermission::Manage | EPermission::Administer;
    for (int aceIndex = 0; aceIndex < std::ssize(acl.Entries); ++aceIndex) {
        const auto& entry = acl.Entries[aceIndex];
        try {
            ValidateAceCorrect(entry);
            // clang-format off
            THROW_ERROR_EXCEPTION_IF(Any(entry.Permissions & ~OperationPermissions), "Only %Qlv, %Qlv and %Qlv permissions are allowed in operation ACL, got %Qlv",
                EPermission::Read,
                EPermission::Manage,
                EPermission::Administer,
                entry.Permissions);
            // clang-format on
        } catch (const std::exception& ex) {
            THROW_ERROR TError("Invalid vanilla operation ACL entry %v", aceIndex)
                .With("ace_index", aceIndex)
                .With(TError(ex));
        }
    }
}

IMapNodePtr BuildVanillaOperationSpec(const TVanillaSpec& spec)
{
    if (spec.Acl) {
        ValidateVanillaOperationAcl(*spec.Acl);
    }

    // clang-format off
    auto node = BuildYsonNodeFluently()
        .BeginMap()
            .Item("max_speculative_job_count_per_task").Value(0)
            .Item("max_failed_job_count").Value(spec.MaxFailedJobCount)
            .Item("max_stderr_count").Value(spec.MaxStderrCount)
            .Item("alias").Value(spec.Alias)
            .Item("secret_env").Value(spec.SecretEnv)
            .DoIf(spec.Pool.has_value(), [&] (auto fluent) {
                fluent.Item("pool").Value(*spec.Pool);
            })
            .DoIf(spec.Title.has_value(), [&] (auto fluent) {
                fluent.Item("title").Value(*spec.Title);
            })
            .DoIf(spec.UsePorto, [&] (auto fluent) {
                fluent.Item("scheduling_tag_filter").Value("porto");
            })
            .DoIf(static_cast<bool>(spec.Description), [&] (auto fluent) {
                fluent.Item("description").Value(spec.Description);
            })
            .OptionalItem("acl", spec.Acl)
            .Item("annotations").BeginMap()
                .Item("solomon_resolver_tag").Value(spec.SolomonResolverTag)
                .Item("solomon_resolver_ports").BeginList()
                    .Item().Value(spec.MonitoringPort)
                .EndList()
            .EndMap()
            .Item("tasks").DoMapFor(spec.Tasks, [&] (auto fluent, const TVanillaTaskSpec& task) {
                fluent.Item(task.Name).BeginMap()
                    .Item("job_count").Value(task.JobCount)
                    .Item("command").Value(task.Command)
                    .Item("memory_limit").Value(task.MemoryLimit)
                    .Item("cpu_limit").Value(task.CpuLimit)
                    .DoIf(task.SetContainerCpuLimit, [&] (auto fluent) {
                        fluent.Item("set_container_cpu_limit").Value(true);
                    })
                    .DoIf(task.EnableRpcProxyInJobProxy, [&] (auto fluent) {
                        fluent.Item("enable_rpc_proxy_in_job_proxy").Value(true);
                    })
                    .DoIf(task.PortCount > 0, [&] (auto fluent) {
                        fluent.Item("port_count").Value(task.PortCount);
                    })
                    .Item("file_paths").DoListFor(task.Files, [&] (auto fluent, const TVanillaJobFile& file) {
                        fluent.Item()
                            .BeginAttributes()
                                .Item("file_name").Value(file.FileName)
                                .DoIf(file.Executable, [&] (auto attributes) {
                                    attributes.Item("executable").Value(true);
                                })
                            .EndAttributes()
                            .Value(file.CypressPath);
                    })
                    .Item("environment").BeginMap()
                        .Item("YT_FLOW_MODE").Value(task.FlowMode)
                        .Item("YT_FLOW_CPU_LIMIT").Value(ToString(task.CpuLimit))
                        .DoFor(task.Environment, [&] (auto fluent, const auto& pair) {
                            fluent.Item(pair.first).Value(pair.second);
                        })
                    .EndMap()
                    .DoIf(!task.Layers.empty(), [&] (auto fluent) {
                        fluent.Item("layer_paths").DoListFor(task.Layers, [&] (auto fluent, const NYPath::TYPath& layer) {
                            fluent.Item().Value(layer);
                        });
                    })
                    .DoIf(task.SystemLayerPath.has_value(), [&] (auto fluent) {
                        fluent.Item("system_layer_path").Value(*task.SystemLayerPath);
                    })
                    .DoIf(task.DockerImage.has_value(), [&] (auto fluent) {
                        fluent.Item("docker_image").Value(*task.DockerImage);
                    })
                    .DoIf(task.NetworkProject.has_value(), [&] (auto fluent) {
                        fluent.Item("network_project").Value(*task.NetworkProject);
                    })
                .EndMap();
            })
        .EndMap();
    // clang-format on

    return node->AsMap();
}

namespace {

constexpr TStringBuf FlowUiDescriptionKey = "Flow UI";
constexpr TStringBuf FlowUiLinkTitle = "Open pipeline graph";

INodePtr BuildFlowUiLinkNode(const TPipelineUiLink& link, const NYPath::TYPath& pipelinePath)
{
    auto node = GetEphemeralNodeFactory()->CreateMap();
    node->AddChild("href", ConvertToNode(link.Href));
    node->AddChild("text", ConvertToNode(Format("%v:%v", link.Cluster, pipelinePath)));
    node->AddChild("title", ConvertToNode(FlowUiLinkTitle));
    node->MutableAttributes()->Set("_type_tag", "url");
    return node;
}

bool IsSupportedDescription(const INodePtr& description)
{
    return description->GetType() == ENodeType::Map && !description->Attributes().Contains("_type_tag");
}

TString GetSecretEnvOrThrow(const std::string& name)
{
    auto value = GetEnv(TString(name));
    THROW_ERROR_EXCEPTION_IF(value.empty(),
        "Secret environment variable %Qv (declared in \"secret_env\") is not set",
        name);
    return value;
}

} // namespace

IMapNodePtr WithFlowPipelineUiLink(
    const IMapNodePtr& operationSpec,
    const std::string& pipelineCluster,
    const NYPath::TYPath& pipelinePath) noexcept
{
    try {
        auto configuredLinkProvider = GetConfiguredPipelineUiLinkProvider();
        const auto& linkProvider = configuredLinkProvider ? configuredLinkProvider : GetPipelineUiLinkProvider();
        if (!linkProvider) {
            return operationSpec;
        }

        auto description = operationSpec->FindChild("description");
        if (description && !IsSupportedDescription(description)) {
            return operationSpec;
        }

        auto link = linkProvider(pipelineCluster, pipelinePath);
        bool hasFlowUiEntry = description && description->AsMap()->FindChild(std::string(FlowUiDescriptionKey));
        if (!link && !hasFlowUiEntry) {
            return operationSpec;
        }

        auto linkedSpec = CloneNode(operationSpec)->AsMap();
        auto linkedDescription = linkedSpec->FindChild("description");
        if (!linkedDescription) {
            linkedDescription = GetEphemeralNodeFactory()->CreateMap();
            linkedSpec->AddChild("description", linkedDescription);
        }
        linkedDescription->AsMap()->RemoveChild(std::string(FlowUiDescriptionKey));
        if (link) {
            linkedDescription->AsMap()->AddChild(std::string(FlowUiDescriptionKey), BuildFlowUiLinkNode(*link, pipelinePath));
        }
        return linkedSpec;
    } catch (const std::exception& ex) {
        YT_LOG_WARNING(ex, "Failed to add the Flow UI link to the vanilla operation description");
        return operationSpec;
    }
}

void ValidateSecretEnv(const std::vector<std::string>& secretEnv)
{
    for (const auto& name : secretEnv) {
        GetSecretEnvOrThrow(name);
    }
}

void InjectSecureVaultFromEnv(const IMapNodePtr& spec)
{
    std::vector<std::string> secretEnv;
    if (auto field = spec->FindChild("secret_env")) {
        secretEnv = ConvertTo<std::vector<std::string>>(field);
        spec->RemoveChild("secret_env");
    }

    auto secureVault = GetEphemeralNodeFactory()->CreateMap();
    secureVault->AddChild("YT_TOKEN", ConvertToNode(NAuth::LoadToken().value()));
    for (const auto& name : secretEnv) {
        secureVault->AddChild(TString(name), ConvertToNode(GetSecretEnvOrThrow(name)));
    }
    spec->AddChild("secure_vault", secureVault);
}

void StripSecureVault(const IMapNodePtr& spec)
{
    spec->RemoveChild("secure_vault");
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
