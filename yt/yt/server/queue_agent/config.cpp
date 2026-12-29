#include "config.h"

#include <yt/yt/server/lib/alert_manager/config.h>

#include <yt/yt/ytlib/api/native/config.h>

#include <yt/yt/ytlib/queue_client/config.h>

#include <yt/yt/client/security_client/public.h>

#include <yt/yt/library/discovery_client/config.h>

#include <yt/yt/library/re2/re2.h>

#include <yt/yt/core/bus/tcp/config.h>

namespace NYT::NQueueAgent {

using namespace NConcurrency;
using namespace NSecurityClient;

////////////////////////////////////////////////////////////////////////////////

void TCypressSynchronizerConfig::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void TCypressSynchronizerDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("pass_period", &TThis::PassPeriod)
        .Default(TDuration::Seconds(1))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("enable", &TThis::Enable)
        .Default(true);
    registrar.Parameter("policy", &TThis::Policy)
        .Default(ECypressSynchronizerPolicy::Polling);
    registrar.Parameter("clusters", &TThis::Clusters)
        .Default();
    registrar.Parameter("write_replicated_table_mapping", &TThis::WriteReplicatedTableMapping)
        .Alias("write_registration_table_mapping")
        .Default(false);
    registrar.Parameter("chaos_replicated_table_queue_agent_stage", &TThis::ChaosReplicatedTableQueueAgentStage)
        .Default(NQueueClient::ProductionStage);
    registrar.Parameter("ignored_object_list", &TThis::IgnoredObjectList)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TMultiConsumerNamesGarbageCollectorDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("pass_period", &TThis::PassPeriod)
        .Default(TDuration::Minutes(1))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("enable", &TThis::Enable)
        .Default(true);
}

////////////////////////////////////////////////////////////////////////////////

void TQueueExportManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("user", &TThis::User)
        .Optional(/*init*/ false);
}

////////////////////////////////////////////////////////////////////////////////

void TQueueAgentConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("stage", &TThis::Stage)
        .NonEmpty();
    registrar.Parameter("queue_export_manager", &TThis::QueueExportManager)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

const TExponentialBackoffOptions TQueueExporterDynamicConfig::DefaultRetryBackoff{
    .InvocationCount = std::numeric_limits<int>::max(),
    .MinBackoff = TDuration::Seconds(1),
    .MaxBackoff = TDuration::Minutes(5),
};

void TQueueExporterDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(true);
    registrar.Parameter("pass_period", &TThis::PassPeriod)
        .Default(TDuration::Seconds(1))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("max_exported_table_count_per_task", &TThis::MaxExportedTableCountPerTask)
        .Default(10);
    registrar.Parameter("retry_backoff", &TThis::RetryBackoff)
        .Default(DefaultRetryBackoff);
    registrar.Parameter("implementation", &TThis::Implementation)
        .Default(EQueueExporterImplementation::Old);
    registrar.Parameter("enable_row_count_check", &TThis::EnableRowCountCheck)
        .Default(true);
    registrar.Parameter("max_hunk_chunk_count_per_fetch", &TThis::MaxHunkChunkCountPerFetch)
        .Default(1000)
        .GreaterThan(0)
        .DontSerializeDefault();
    registrar.Parameter("export_via_cypress_proxy_clusters", &TThis::ExportViaCypressProxyClusters)
        .Default();
    registrar.Parameter("cypress_proxy_export_timeout", &TThis::CypressProxyExportTimeout)
        .Default(TDuration::Minutes(1))
        .GreaterThan(TDuration::Zero());

    registrar.Postprocessor([] (TQueueExporterDynamicConfig* config) {
        THROW_ERROR_EXCEPTION_UNLESS(config->RetryBackoff.InvocationCount == DefaultRetryBackoff.InvocationCount, "Invalid value of \"invocation_count\"");
    });
}

TPeriodicExecutorOptions TQueueExporterDynamicConfig::GetPeriodicExecutorOptions() const
{
    return TPeriodicExecutorOptions{
        .Period = Enable
            ? std::optional(PassPeriod)
            : std::nullopt,
    };
}

////////////////////////////////////////////////////////////////////////////////

void TQueueControllerDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("pass_period", &TThis::PassPeriod)
        .Default(TDuration::Seconds(1))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("enable_automatic_trimming", &TThis::EnableAutomaticTrimming)
        .Default(false);
    registrar.Parameter("trimming_period", &TThis::TrimmingPeriod)
        .Default();
    registrar.Parameter("enable_crt_trim_by_exports", &TThis::EnableCrtTrimByExports)
        .Default(false);
    registrar.Parameter("queue_exporter", &TThis::QueueExporter)
        .Default();
    registrar.Parameter("alert_manager", &TThis::AlertManager)
        .DefaultNew();
    registrar.Parameter("delayed_objects", &TThis::DelayedObjects)
        .Default();
    registrar.Parameter("controller_delay", &TThis::ControllerDelay)
        .Default(TDuration::Zero());
    registrar.Parameter("enable_verbose_logging", &TThis::EnableVerboseLogging)
        .Default(false);
    registrar.Parameter("verbose_logging_objects", &TThis::VerboseLoggingObjects)
        .Default();
    registrar.Parameter("multi_consumer_select_batch_size", &TThis::MultiConsumerSelectBatchSize)
        .GreaterThan(0)
        .Default(10'000);

    registrar.Postprocessor([] (TQueueControllerDynamicConfig* config) {
        if (config->TrimmingPeriod && config->TrimmingPeriod->GetValue() <= 0) {
            THROW_ERROR_EXCEPTION("Invalid \"trimming_period\", if you want to disable trimming, use \"enable_automatic_trimming\" attribute");
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TQueueExportManagerDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("export_rate_limit", &TThis::ExportRateLimit)
        .Default(4);
}

////////////////////////////////////////////////////////////////////////////////

void TQueueAgentDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("pass_period", &TThis::PassPeriod)
        .Default(TDuration::Seconds(1))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("controller_thread_count", &TThis::ControllerThreadCount)
        .Default(4);
    registrar.Parameter("controller", &TThis::Controller)
        .DefaultNew();
    registrar.Parameter("queue_export_manager", &TThis::QueueExportManager)
        .DefaultNew();
    registrar.Parameter("inactive_object_display_limit", &TThis::InactiveObjectDisplayLimit)
        .Default(10)
        .GreaterThanOrEqual(0);
    registrar.Parameter("handle_replicated_objects", &TThis::HandleReplicatedObjects)
        .Default(false);
    registrar.Parameter("queue_agent_channel_request_timeout", &TThis::QueueAgentChannelRequestTimeout)
        .Default(TDuration::Minutes(1))
        .GreaterThan(TDuration::Zero());
}

////////////////////////////////////////////////////////////////////////////////

void TQueueAgentShardingManagerDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("pass_period", &TThis::PassPeriod)
        .Default(TDuration::Seconds(5))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("sync_banned_instances_period", &TThis::SyncBannedInstancesPeriod)
        .Default(TDuration::Seconds(60))
        .GreaterThan(TDuration::Zero());
}

////////////////////////////////////////////////////////////////////////////////

void TQueueAgentBootstrapConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("queue_agent", &TThis::QueueAgent)
        .DefaultNew();
    registrar.Parameter("cypress_synchronizer", &TThis::CypressSynchronizer)
        .DefaultNew();
    registrar.Parameter("abort_on_unrecognized_options", &TThis::AbortOnUnrecognizedOptions)
        .Default(false);
    registrar.Parameter("user", &TThis::User)
        .Default(QueueAgentUserName);
    registrar.Parameter("cypress_annotations", &TThis::CypressAnnotations)
        .Default(NYTree::BuildYsonNodeFluently()
            .BeginMap()
            .EndMap()
        ->AsMap());
    registrar.Parameter("group_id", &TThis::GroupId)
        .Default("/queue_agents");
    registrar.Parameter("dynamic_state", &TThis::DynamicState)
        .DefaultNew();
    registrar.Parameter("cypress_synchronizer_election_manager", &TThis::CypressSynchronizerElectionManager)
        .Alias("election_manager")
        .DefaultNew();
    registrar.Parameter("multi_consumer_names_garbage_collector_election_manager", &TThis::MultiConsumerNamesGarbageCollectorElectionManager)
        .DefaultNew();
    registrar.Parameter("dynamic_config_manager", &TThis::DynamicConfigManager)
        .DefaultNew();
    registrar.Parameter("dynamic_config_path", &TThis::DynamicConfigPath)
        .Default();

    registrar.Postprocessor([] (TThis* config) {
        if (auto& lockPath = config->CypressSynchronizerElectionManager->LockPath; lockPath.empty()) {
            lockPath = config->DynamicState->Root + "/leader_lock";
        }
        if (auto& lockPath = config->MultiConsumerNamesGarbageCollectorElectionManager->LockPath; lockPath.empty()) {
            lockPath = config->DynamicState->Root + "/multi_consumer_names_garbage_collector_leader_lock";
        }
        if (auto& dynamicConfigPath = config->DynamicConfigPath; dynamicConfigPath.empty()) {
            dynamicConfigPath = config->DynamicState->Root + "/config";
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TQueueAgentProgramConfig::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void TQueueAgentComponentDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("member_client", &TThis::MemberClient)
        .DefaultNew();
    registrar.Parameter("discovery_client", &TThis::DiscoveryClient)
        .DefaultNew();

    registrar.Parameter("alert_manager", &TThis::AlertManager)
        .DefaultNew();
    registrar.Parameter("queue_agent_sharding_manager", &TThis::QueueAgentShardingManager)
        .DefaultNew();
    registrar.Parameter("queue_agent", &TThis::QueueAgent)
        .DefaultNew();
    registrar.Parameter("cypress_synchronizer", &TThis::CypressSynchronizer)
        .DefaultNew();
    registrar.Parameter("multi_consumer_names_garbage_collector", &TThis::MultiConsumerNamesGarbageCollector)
        .DefaultNew();
    registrar.Parameter("dynamic_state", &TThis::DynamicState)
        .DefaultNew();
    registrar.Parameter("solomon_exporter", &TThis::SolomonExporter)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueueAgent
