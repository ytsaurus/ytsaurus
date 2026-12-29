#include "config.h"

#include <yt/yt/ytlib/api/internal_proxy/config.h>

#include <yt/yt/ytlib/api/native/config.h>

namespace NYT::NCypressProxy {

////////////////////////////////////////////////////////////////////////////////

void TTestConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable_ground_update_queues_sync", &TThis::EnableGroundUpdateQueuesSync)
        .Default(false);

    registrar.Parameter("enable_user_directory_per_request_sync", &TThis::EnableUserDirectoryPerRequestSync)
        .Default(false);

    registrar.Parameter("ground_update_queues_sync_request_timeout", &TThis::GroundUpdateQueuesSyncRequestTimeout)
        .Default(TDuration::Seconds(10));
}

////////////////////////////////////////////////////////////////////////////////

void TCypressProxyBootstrapConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("abort_on_unrecognized_options", &TThis::AbortOnUnrecognizedOptions)
        .Default(false);

    registrar.Parameter("dynamic_config_manager", &TThis::DynamicConfigManager)
        .DefaultCtor([] {
            auto config = New<NDynamicConfig::TDynamicConfigManagerConfig>();
            config->IgnoreConfigAbsence = true;
            return config;
        });

    registrar.Parameter("user_directory_synchronizer", &TThis::UserDirectorySynchronizer)
        .DefaultNew();

    registrar.Parameter("heartbeat_period", &TThis::HeartbeatPeriod)
        .Default(TDuration::Seconds(15));

    registrar.Parameter("api_service", &TThis::ApiService)
        .DefaultNew();

    registrar.Parameter("testing", &TThis::Testing)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

void TCypressProxyProgramConfig::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void TObjectServiceDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("allow_bypass_master_resolve", &TThis::AllowBypassMasterResolve)
        .Default(false);

    registrar.Parameter("distributed_throttler", &TThis::DistributedThrottler)
        .DefaultNew();

    registrar.Parameter("enable_per_user_request_weight_throttling", &TThis::EnablePerUserRequestWeightThrottling)
        .Default(false);

    registrar.Parameter("default_per_user_read_request_weight_throttler", &TThis::DefaultPerUserReadRequestWeightThrottler)
        .DefaultNew();
    registrar.Parameter("default_per_user_write_request_weight_throttler", &TThis::DefaultPerUserWriteRequestWeightThrottler)
        .DefaultNew();

    registrar.Parameter("forwarded_request_timeout_reserve", &TThis::ForwardedRequestTimeoutReserve)
        .Default(TDuration::Seconds(3));

    registrar.Parameter("enable_fast_path_prerequisite_transaction_check", &TThis::EnableFastPathPrerequisiteTransactionCheck)
        .Default(true);

    registrar.Parameter("sync_ground_update_queue_on_every_request", &TThis::SyncGroundUpdateQueueOnEveryRequest)
        .Default(false);

    registrar.Postprocessor([] (TThis* config) {
        THROW_ERROR_EXCEPTION_IF(
            config->DistributedThrottler->Mode == NDistributedThrottler::EDistributedThrottlerMode::Precise,
            "Cypress proxies distributed throttler's mode cannot be set to %Qv",
            NDistributedThrottler::EDistributedThrottlerMode::Precise);
    });
}

////////////////////////////////////////////////////////////////////////////////

void TSequoiaResponseKeeperDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(false);
}

////////////////////////////////////////////////////////////////////////////////

void TBanServiceDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(false);
    registrar.Parameter("use_in_object_service", &TThis::UseInObjectService)
        .Default(false);
    registrar.Parameter("cache_refresh_period", &TThis::CacheRefreshPeriod)
        .Default(TDuration::Seconds(30));
    registrar.Parameter("cross_cluster_replicated_state", &TThis::CrossClusterReplicatedState)
        .Default();
    registrar.Postprocessor([] (TThis* config) {
        THROW_ERROR_EXCEPTION_IF(
            config->UseInObjectService && !config->Enable,
            "Ban service must be enabled for usage");
        THROW_ERROR_EXCEPTION_IF(
            config->Enable && !config->CrossClusterReplicatedState,
            "\"cross_cluster_replicated_state\" must be configured for enabled ban service");
    });
}

////////////////////////////////////////////////////////////////////////////////

void TUserDirectorySynchronizerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("sync_period", &TThis::SyncPeriod)
        .Default(TDuration::Seconds(60));
    registrar.Parameter("sync_splay", &TThis::SyncSplay)
        .Default(TDuration::Seconds(30));
}

////////////////////////////////////////////////////////////////////////////////

void TCypressProxyDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("object_service", &TThis::ObjectService)
        .DefaultNew();
    registrar.Parameter("response_keeper", &TThis::ResponseKeeper)
        .DefaultNew();
    registrar.Parameter("ban_service", &TThis::BanService)
        .DefaultNew();
    registrar.Parameter("api_service", &TThis::ApiService)
        .DefaultNew();
    registrar.Parameter("queue_export", &TThis::QueueExport)
        .DefaultNew();
    registrar.Parameter("thread_pool_size", &TThis::ThreadPoolSize)
        .Default(DefaultThreadPoolSize);
    registrar.Parameter("default_get_response_size_limit", &TThis::DefaultGetResponseSizeLimit)
        .Default(1'000);
    registrar.Parameter("select_subtree_rows_limit", &TThis::SelectSubtreeRowsLimit)
       .GreaterThanOrEqual(100)
       .Default(1'000'000);
    registrar.Parameter("default_vectorized_subbatch_size", &TThis::DefaultVectorizedSubbatchSize)
        .Default(100);
    registrar.Parameter("vectorized_subbatch_size_overrides", &TThis::VectorizedSubbatchSizeOverrides)
        .Default();
    registrar.Parameter("enable_access_log", &TThis::EnableAccessLog)
        .Default(false);
    registrar.Parameter("enable_recursive_copy_access_log", &TThis::EnableRecursiveCopyAccessLog)
        .Default(false);
    registrar.Parameter("solomon_exporter", &TThis::SolomonExporter)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressProxy
