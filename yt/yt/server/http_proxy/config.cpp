#include "config.h"

#include "private.h"

#include <yt/yt/server/http_proxy/clickhouse/config.h>

#include <yt/yt/server/lib/cypress_registrar/config.h>

#include <yt/yt/server/lib/security_server/config.h>

#include <yt/yt/ytlib/api/native/config.h>

#include <yt/yt/ytlib/dynamic_table_access_log/config.h>

#include <yt/yt/ytlib/misc/memory_usage_tracker.h>

#include <yt/yt/ytlib/security_client/config.h>

#include <yt/yt/library/auth_server/config.h>

#include <yt/yt/library/signature/components/config.h>

#include <yt/yt/client/driver/config.h>

#include <yt/yt/client/api/config.h>

#include <yt/yt/core/https/config.h>

#include <yt/yt/core/bus/tcp/config.h>

#include <yt/yt/core/ytree/fluent.h>

namespace NYT::NHttpProxy {

using namespace NYTree;
using namespace NAuth;

////////////////////////////////////////////////////////////////////////////////

void TProfilingEndpointProviderConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("component_type", &TThis::ComponentType);
    registrar.Parameter("name", &TThis::Name)
        .Default();
    registrar.Parameter("monitoring_port", &TThis::MonitoringPort);
    registrar.Parameter("shards", &TThis::Shards)
        .Default({"all"});
    registrar.Parameter("include_port_in_instance_name", &TThis::IncludePortInInstanceName)
        .Default(false);
}

std::string TProfilingEndpointProviderConfig::GetName() const
{
    return Name.value_or(FormatEnum(ComponentType));
}

void TSolomonProxyConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("endpoint_providers", &TThis::EndpointProviders)
        .Default();

    registrar.Postprocessor([] (TThis* config) {
        THashSet<std::string> names;
        for (const auto& endpointProvider : config->EndpointProviders) {
            auto name = endpointProvider->GetName();
            if (!names.insert(name).second) {
                THROW_ERROR_EXCEPTION("Duplicate endpoint provider name %Qv", name);
            }
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TCoordinatorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(false);
    registrar.Parameter("announce", &TThis::Announce)
        .Default(true);

    registrar.Parameter("public_fqdn", &TThis::PublicFqdn)
        .Default();
    registrar.Parameter("default_role_filter", &TThis::DefaultRoleFilter)
        .Default(NApi::DefaultHttpProxyRole);

    registrar.Parameter("heartbeat_interval", &TThis::HeartbeatInterval)
        .Default(TDuration::Seconds(5));
    registrar.Parameter("death_age", &TThis::DeathAge)
        .Default(TDuration::Minutes(2));
    registrar.Parameter("read_only_death_age", &TThis::ReadOnlyDeathAge)
        .Default(TDuration::Minutes(60));
    registrar.Parameter("cypress_timeout", &TThis::CypressTimeout)
        .Default(TDuration::Seconds(30));
    registrar.Parameter("orchid_timeout", &TThis::OrchidTimeout)
        .Default(TDuration::Seconds(5));

    registrar.Parameter("show_ports", &TThis::ShowPorts)
        .Default(false);

    registrar.Parameter("load_average_weight", &TThis::LoadAverageWeight)
        .Default(1.0);
    registrar.Parameter("network_load_weight", &TThis::NetworkLoadWeight)
        .Default(50);
    registrar.Parameter("randomness_weight", &TThis::RandomnessWeight)
        .Default(1);
    registrar.Parameter("dampening_weight", &TThis::DampeningWeight)
        .Default(0.3);

    registrar.Parameter("cypress_registrar", &TThis::CypressRegistrar)
        .DefaultNew();

    registrar.Postprocessor([] (TThis* config) {
        if (!config->CypressRegistrar->AliveChildTtl) {
            config->CypressRegistrar->AliveChildTtl = config->DeathAge;
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TDelayBeforeCommand::Register(TRegistrar registrar)
{
    registrar.Parameter("delay", &TThis::Delay);
    registrar.Parameter("parameter_path", &TThis::ParameterPath);
    registrar.Parameter("substring", &TThis::Substring);
}

void TApiTestingOptions::Register(TRegistrar registrar)
{
    registrar.Parameter("delay_before_command", &TThis::DelayBeforeCommand)
        .Default();

    registrar.Parameter("heap_profiler", &TThis::HeapProfiler)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

void TFramingConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("keep_alive_period", &TThis::KeepAlivePeriod)
        .Default(TDuration::Seconds(5));

    registrar.Parameter("enable", &TThis::Enable)
        .Default(true);
}

////////////////////////////////////////////////////////////////////////////////

void TMemoryLimitsConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("total", &TThis::Total)
        .Optional()
        .GreaterThanOrEqual(0);
}

void TMemoryLimitRatiosConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("total_memory_limit_ratio", &TThis::TotalMemoryLimitRatio)
        .Default(0.9)
        .InRange(0.0, 1.0);

    registrar.Parameter("heavy_request_memory_limit_ratio", &TThis::HeavyRequestMemoryLimitRatio)
        .Default(0.9)
        .InRange(0.0, 1.0);

    registrar.Parameter("default_user_memory_limit_ratio", &TThis::DefaultUserMemoryLimitRatio)
        .Optional()
        .InRange(0.0, 1.0);

    registrar.Parameter("user_to_memory_limit_ratio", &TThis::UserToMemoryLimitRatio)
        .Default();

    registrar.Postprocessor([&] (TMemoryLimitRatiosConfig* config) {
        for (const auto& [name, value] : config->UserToMemoryLimitRatio) {
            if (value > 1 || value < 0) {
                THROW_ERROR_EXCEPTION("User ratio must be in range [0, 1]")
                    .With("user_name", name)
                    .With("user_ratio", value);
            }
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TCommandMemoryReservationConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("reservation", &TThis::Reservation)
        .Optional()
        .GreaterThanOrEqual(0);
}

void THeavyRequestMemoryReservationConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(false);

    registrar.Parameter("overhead", &TThis::Overhead)
        .Default(16_MB)
        .GreaterThanOrEqual(0);

    registrar.Parameter("default_reservation", &TThis::DefaultReservation)
        .Default(16_MB)
        .GreaterThanOrEqual(0);

    registrar.Parameter("commands", &TThis::Commands)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TApiConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("ban_cache_expiration_time", &TThis::BanCacheExpirationTime)
        .Default(TDuration::Seconds(60));

    registrar.Parameter("concurrency_limit", &TThis::ConcurrencyLimit)
        .Default(1024);

    registrar.Parameter("cors", &TThis::Cors)
        .DefaultNew();

    registrar.Parameter("force_tracing", &TThis::ForceTracing)
        .Default(false);

    registrar.Parameter("cpu_update_period", &TThis::CpuUpdatePeriod)
        .Default(TDuration::Seconds(5));
    registrar.Parameter("user_access_validator", &TThis::UserAccessValidator)
        .DefaultNew();

    registrar.Parameter("testing", &TThis::TestingOptions)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TApiDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("framing", &TThis::Framing)
        .DefaultNew();

    registrar.Parameter("formats", &TThis::Formats)
        .Default();

    registrar.Parameter("default_user_concurrency_limit_ratio", &TThis::DefaultUserConcurrencyLimitRatio)
        .Default(1)
        .InRange(0.0, 1.0);

    registrar.Parameter("user_to_concurrency_limit_ratio", &TThis::UserToConcurrencyLimitRatio)
        .Default();

    registrar.Parameter("enable_allocation_tags", &TThis::EnableAllocationTags)
        .Default(true);

    registrar.Parameter("user_access_validator", &TThis::UserAccessValidator)
        .DefaultNew();

    registrar.Parameter("use_compression_thread_pool", &TThis::UseCompressionThreadPool)
        .Default(true);

    registrar.Parameter("default_memory_limit_ratios", &TThis::DefaultMemoryLimitRatios)
        .DefaultNew();

    registrar.Parameter("role_to_memory_limit_ratios", &TThis::RoleToMemoryLimitRatios)
        .Default();

    registrar.Parameter("heavy_request_memory_reservation", &TThis::HeavyRequestMemoryReservation)
        .DefaultNew();

    registrar.Postprocessor([&] (TApiDynamicConfig* config) {
        for (const auto& [name, value] : config->UserToConcurrencyLimitRatio) {
            if (value > 1 || value < 0) {
                THROW_ERROR_EXCEPTION("User ratio must be less than 1 and greater than 0")
                    .With("user_name", name)
                    .With("user_ratio", value);
            }
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TAccessCheckerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enabled", &TThis::Enabled)
        .Default(false);

    registrar.Parameter("path_prefix", &TThis::PathPrefix)
        .Default("//sys/http_proxy_roles");

    registrar.Parameter("use_access_control_objects", &TThis::UseAccessControlObjects)
        .Default(false);
}

////////////////////////////////////////////////////////////////////////////////

void TAccessCheckerDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enabled", &TThis::Enabled)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TProxyBootstrapConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("port", &TThis::Port)
        .Default(80);
    registrar.Parameter("thread_count", &TThis::ThreadCount)
        .Default(16);
    registrar.Parameter("heavy_command_thread_pool_size", &TThis::HeavyCommandThreadPoolSize)
        .GreaterThan(0)
        .Optional();
    registrar.Parameter("http_server", &TThis::HttpServer)
        .DefaultNew();
    registrar.Parameter("https_server", &TThis::HttpsServer)
        .Optional();
    registrar.Parameter("tvm_only_http_server", &TThis::TvmOnlyHttpServer)
        .Optional();
    registrar.Parameter("tvm_only_https_server", &TThis::TvmOnlyHttpsServer)
        .Optional();
    registrar.Parameter("chyt_http_server", &TThis::ChytHttpServer)
        .Optional();
    registrar.Parameter("chyt_https_server", &TThis::ChytHttpsServer)
        .Optional();

    registrar.Postprocessor([] (TThis* config) {
        config->HttpServer->Port = config->Port;
    });

    registrar.Parameter("addresses", &TThis::Addresses)
        .Default();

    registrar.Parameter("driver", &TThis::Driver)
        .Default();
    registrar.Parameter("auth", &TThis::Auth)
        .DefaultNew();
    registrar.Parameter("tvm_only_auth", &TThis::TvmOnlyAuth)
        .Optional();

    registrar.Parameter("ui_redirect_url", &TThis::UIRedirectUrl)
        .Default();

    registrar.Parameter("retry_request_queue_size_limit_exceeded", &TThis::RetryRequestQueueSizeLimitExceeded)
        .Default(true);

    registrar.Parameter("role", &TThis::Role)
        .Default(NApi::DefaultHttpProxyRole);

    registrar.Parameter("coordinator", &TThis::Coordinator)
        .DefaultNew();
    registrar.Parameter("api", &TThis::Api)
        .DefaultNew();

    registrar.Parameter("access_checker", &TThis::AccessChecker)
        .DefaultNew();

    registrar.Parameter("clickhouse", &TThis::ClickHouse)
        .DefaultNew();

    registrar.Parameter("cypress_annotations", &TThis::CypressAnnotations)
        .Default(NYTree::BuildYsonNodeFluently()
            .BeginMap()
            .EndMap()
        ->AsMap());

    registrar.Parameter("abort_on_unrecognized_options", &TThis::AbortOnUnrecognizedOptions)
        .Default(false);

    registrar.Parameter("cancel_fiber_on_connection_close", &TThis::CancelFiberOnConnectionClose)
        .Default(false);

    registrar.Parameter("default_network", &TThis::DefaultNetwork)
        .Default(NBus::DefaultNetworkName);
    registrar.Parameter("networks", &TThis::Networks)
        .Default();

    registrar.Parameter("dynamic_config_manager", &TThis::DynamicConfigManager)
        .DefaultNew();

    registrar.Parameter("persistent_state_path", &TThis::PersistentStatePath)
        .Optional();
    registrar.Parameter("persistent_state_master_check_timeout", &TThis::PersistentStateMasterCheckTimeout)
        .Default(TDuration::Seconds(5))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("versioned_blob_storage", &TThis::VersionedBlobStorage)
        .DefaultNew();

    registrar.Parameter("dynamic_config_path", &TThis::DynamicConfigPath)
        .Default("//sys/http_proxies/@config");
    registrar.Parameter("use_tagged_dynamic_config", &TThis::UseTaggedDynamicConfig)
        .Default(false);

    registrar.Parameter("memory_limits", &TThis::MemoryLimits)
        .DefaultNew();

    registrar.Parameter("solomon_proxy", &TThis::SolomonProxy)
        .DefaultNew();

    registrar.Parameter("heap_profiler", &TThis::HeapProfiler)
        .DefaultNew();

    registrar.Parameter("signature_components", &TThis::SignatureComponents)
        .DefaultNew();

    registrar.Preprocessor([] (TThis* config) {
        config->ClusterConnectionDynamicConfigPolicy = NApi::NNative::EClusterConnectionDynamicConfigPolicy::FromClusterDirectoryWithStaticPatch;
        config->DynamicConfigManager->IgnoreConfigAbsence = true;
    });

    registrar.Postprocessor([] (TThis* config) {
        if (!config->TvmOnlyAuth && config->Auth && config->Auth->TvmService) {
            auto auth = New<TAuthenticationManagerConfig>();
            auth->TvmService = CloneYsonStruct(config->Auth->TvmService);
            auth->BlackboxService = CloneYsonStruct(config->Auth->BlackboxService);
            auth->BlackboxTicketAuthenticator = CloneYsonStruct(config->Auth->BlackboxTicketAuthenticator);

            config->TvmOnlyAuth = auth;
        }
    });

    registrar.Postprocessor([] (TThis* config) {
        if ((config->TvmOnlyHttpServer || config->TvmOnlyHttpsServer) && !config->TvmOnlyAuth) {
            THROW_ERROR_EXCEPTION("\"tvm_only_auth\" must be configured when using \"tvm_only_http_server\" or \"tvm_only_https_server\"");
        }
    });
    registrar.Postprocessor([] (TThis* config) {
        auto setCancelFiberOnConnectionClose = [&] (const auto& serverConfig) {
            if (serverConfig && !serverConfig->CancelFiberOnConnectionClose) {
                serverConfig->CancelFiberOnConnectionClose = config->CancelFiberOnConnectionClose;
            }
        };
        setCancelFiberOnConnectionClose(config->HttpServer);
        setCancelFiberOnConnectionClose(config->HttpsServer);
        setCancelFiberOnConnectionClose(config->TvmOnlyHttpServer);
        setCancelFiberOnConnectionClose(config->TvmOnlyHttpsServer);
        setCancelFiberOnConnectionClose(config->ChytHttpServer);
        setCancelFiberOnConnectionClose(config->ChytHttpsServer);
    });
}

////////////////////////////////////////////////////////////////////////////////

void TProxyProgramConfig::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void TProxyDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("api", &TThis::Api)
        .DefaultNew();

    registrar.Parameter("tracing", &TThis::Tracing)
        .DefaultNew();

    registrar.Parameter("fitness_function", &TThis::FitnessFunction)
        .Default();

    registrar.Parameter("relax_csrf_check", &TThis::RelaxCsrfCheck)
        .Default(false);

    registrar.Parameter("cpu_weight", &TThis::CpuWeight)
        .Default(1);
    registrar.Parameter("cpu_wait_weight", &TThis::CpuWaitWeight)
        .Default(10);
    registrar.Parameter("concurrent_requests_weight", &TThis::ConcurrentRequestsWeight)
        .Default(10);

    registrar.Parameter("clickhouse", &TThis::ClickHouse)
        .DefaultNew();

    registrar.Parameter("access_checker", &TThis::AccessChecker)
        .DefaultNew();

    registrar.Parameter("access_logger", &TThis::AccessLogger)
        .DefaultNew();

    registrar.Parameter("bus_server", &TThis::BusServer)
        .DefaultNew();

    registrar.Parameter("memory_limits", &TThis::MemoryLimits)
        .DefaultNew();

    // NB(pavook): Static config is used when the dynamic config is missing.
    registrar.Parameter("signature_components", &TThis::SignatureComponents)
        .Optional();

    registrar.Parameter("master_cell_directory_synchronizer", &TThis::MasterCellDirectorySynchronizer)
        .DefaultNew();

    registrar.Parameter("memory_tracker", &TThis::MemoryTracker)
        .DefaultNew();

    registrar.Parameter("auth", &TThis::Auth)
        .DefaultNew();

    registrar.Parameter("heavy_command_thread_pool_size", &TThis::HeavyCommandThreadPoolSize)
        .GreaterThan(0)
        .Optional();

    registrar.Parameter("solomon_exporter", &TThis::SolomonExporter)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NHttpProxy
