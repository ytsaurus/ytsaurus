#include "config.h"

#include <yt/yt/ytlib/api/native/config.h>

#include <yt/yt/client/security_client/public.h>

#include <yt/yt/library/auth/auth.h>

#include <yt/yt/core/bus/tcp/config.h>

#include <yt/yt/core/misc/fs.h>

#include <yt/yt/core/ytree/fluent.h>

#include <yt/yql/plugin/process/config.h>

#include <util/string/vector.h>

#include <array>
#include <utility>

namespace NYT::NYqlAgent {

using namespace NSecurityClient;
using namespace NAuth;
using namespace NYqlClient;
using namespace NYqlPlugin;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

void TTokenServiceConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("unix_socket_path", &TThis::UnixSocketPath)
        .NonEmpty();
}

////////////////////////////////////////////////////////////////////////////////

void TYqlAgentConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("token_expiration_timeout", &TThis::TokenExpirationTimeout)
        .Default(TDuration::Minutes(20));
    registrar.Parameter("refresh_token_period", &TThis::RefreshTokenPeriod)
        .Default(TDuration::Minutes(10));
    registrar.Parameter("issue_token_attempts", &TThis::IssueTokenAttempts)
        .Default(10);
    registrar.Parameter("yql_thread_count", &TThis::YqlThreadCount)
        .Default(64);
    registrar.Parameter("max_supported_yql_version", &TThis::MaxSupportedYqlVersion)
        .Default();
    registrar.Parameter("default_yql_ui_version", &TThis::DefaultYqlUIVersion)
        .Default("2026.01");
    registrar.Parameter("allow_not_released_yql_versions", &TThis::AllowNotReleasedYqlVersions)
        .Default();
    registrar.Parameter("insecure_secret_path_subjects", &TThis::InsecureSecretPathSubjects)
        .Default();
    registrar.Parameter("use_token_resolver", &TThis::UseTokenResolver)
        .Default(false);
    registrar.Parameter("token_service", &TThis::TokenService)
        .Default();
    registrar.Parameter("use_qtworker_yql_plugin", &TThis::UseQtWorkerYqlPlugin)
        .Default(false);
    registrar.Parameter("qtworker_inspector_port", &TThis::QtWorkerInspectorPort)
        .Default(32391);
    registrar.Parameter("qtworker_gateways_config_path", &TThis::QtWorkerGatewaysConfigPath)
        .Default();
    registrar.Parameter("udf_meta_path", &TThis::UdfMetaPath)
        .Default();
    registrar.Parameter("udf_meta_user", &TThis::UdfMetaUser)
        .Default();

    registrar.Postprocessor([] (TThis* config) {
        if (config->UseTokenResolver && !config->TokenService) {
            THROW_ERROR_EXCEPTION(
                "\"token_service\" must be specified when \"use_token_resolver\" is true");
        }
        if (config->UseQtWorkerYqlPlugin && !config->QtWorkerGatewaysConfigPath) {
            THROW_ERROR_EXCEPTION(
                "\"qtworker_gateways_config_path\" must be specified when \"use_qtworker_yql_plugin\" is true");
        }

        if (config->ProcessPluginConfig->Enabled && !config->UseQtWorkerYqlPlugin) {
            auto fileStorageConfig = config->FileStorageConfig->AsMap();
            auto pathNode = fileStorageConfig->FindChild("path");
            if (!pathNode ||
                !NFS::IsAbsolutePath(pathNode->GetValue<TString>()))
            {
                THROW_ERROR_EXCEPTION(
                    "\"file_storage.path\" must be an absolute path when process plugin is enabled");
            }
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TYqlAgentDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("max_simultaneous_queries", &TThis::MaxSimultaneousQueries)
        .Default(63);
    registrar.Parameter("state_check_period", &TThis::StateCheckPeriod)
        .Default(TDuration::Seconds(15));
    registrar.Parameter("proto_configs_update_period", &TThis::ProtoConfigsUpdatePeriod)
        .Default(TDuration::Seconds(5));
    registrar.Parameter("gateways", &TThis::GatewaysConfig)
        .Default(GetEphemeralNodeFactory()->CreateMap())
        .ResetOnLoad();
    registrar.Parameter("default_yql_ui_version", &TThis::DefaultYqlUIVersion)
        .Default();
    registrar.Parameter("allow_not_released_yql_versions", &TThis::AllowNotReleasedYqlVersions)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TYqlAgentServerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("yql_agent", &TThis::YqlAgent)
        .DefaultNew();
    registrar.Parameter("abort_on_unrecognized_options", &TThis::AbortOnUnrecognizedOptions)
        .Default(false);
    registrar.Parameter("user", &TThis::User)
        // TODO(babenko): migrate to std::string
        .Default(TString(YqlAgentUserName));
    registrar.Parameter("cypress_annotations", &TThis::CypressAnnotations)
        .Default(BuildYsonNodeFluently()
            .BeginMap()
            .EndMap()
        ->AsMap());
    registrar.Parameter("root", &TThis::Root)
        .Default("//sys/yql_agent");
    registrar.Parameter("dynamic_config_manager", &TThis::DynamicConfigManager)
        .DefaultNew();
    registrar.Parameter("dynamic_config_path", &TThis::DynamicConfigPath)
        .Default();

    registrar.Parameter("proto_dynamic_configs_path", &TThis::ProtoDynamicConfigsPath)
        .Default();
    registrar.Parameter("supported_flavors", &TThis::SupportedFlavors)
        .Default({TString(DefaultFlavor)});

    registrar.Postprocessor([] (TThis* config) {
        if (auto& dynamicConfigPath = config->DynamicConfigPath; dynamicConfigPath.empty()) {
            dynamicConfigPath = config->Root + "/config";
        }
        if (auto& protoDynamicConfigsPath = config->ProtoDynamicConfigsPath; protoDynamicConfigsPath.empty()) {
            protoDynamicConfigsPath = config->Root + "/proto_gateways";
        }
    });
    registrar.Postprocessor([] (TThis* config) {
        if (auto& udfMetaPath = config->YqlAgent->UdfMetaPath; udfMetaPath.empty()) {
            udfMetaPath = config->Root + "/udfs/_meta";
        }
    });
};

////////////////////////////////////////////////////////////////////////////////

void TYqlAgentServerDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("yql_agent", &TThis::YqlAgent)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NYqlAgent
