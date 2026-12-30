#include "config.h"

#include <yt/yt/server/master/cell_server/config.h>

#include <yt/yt/server/master/chaos_server/config.h>

#include <yt/yt/server/master/chunk_server/config.h>

#include <yt/yt/server/master/cypress_server/config.h>

#include <yt/yt/server/master/incumbent_server/config.h>

#include <yt/yt/server/master/journal_server/config.h>

#include <yt/yt/server/master/node_tracker_server/config.h>

#include <yt/yt/server/master/object_server/config.h>

#include <yt/yt/server/master/plugin_server/config.h>

#include <yt/yt/server/master/security_server/config.h>

#include <yt/yt/server/master/sequoia_server/config.h>

#include <yt/yt/server/master/scheduler_pool_server/config.h>

#include <yt/yt/server/master/table_server/config.h>

#include <yt/yt/server/master/tablet_server/config.h>

#include <yt/yt/server/master/transaction_server/config.h>

#include <yt/yt/server/lib/hive/config.h>

#include <yt/yt/server/lib/election/config.h>

#include <yt/yt/server/lib/lease_server/config.h>

#include <yt/yt/server/lib/timestamp_server/config.h>

#include <yt/yt/server/lib/transaction_supervisor/config.h>

#include <yt/yt/ytlib/api/native/config.h>

#include <yt/yt/ytlib/auth/config.h>

#include <yt/yt/ytlib/election/config.h>

#include <yt/yt/ytlib/hive/config.h>

#include <yt/yt/ytlib/queue_client/public.h>

#include <yt/yt/ytlib/transaction_client/config.h>

#include <yt/yt/library/program/config.h>

#include <yt/yt/library/tracing/jaeger/config.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/node_tracker_client/node_directory.h>

#include <yt/yt/client/transaction_client/config.h>

#include <yt/yt/core/logging/config.h>

#include <yt/yt/core/misc/fs.h>

#include <yt/yt/core/net/config.h>

#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/core/bus/tcp/config.h>

namespace NYT::NCellMaster {

using namespace NObjectClient;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

void TMasterHydraManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("response_keeper", &TThis::ResponseKeeper)
        .DefaultNew();
    registrar.Parameter("snapshot_background_thread_count", &TThis::SnapshotBackgroundThreadCount)
        .GreaterThanOrEqual(0)
        .Default(8);
}

////////////////////////////////////////////////////////////////////////////////

void TMasterConnectionConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("rpc_timeout", &TThis::RpcTimeout)
        .Default(TDuration::Seconds(30));

    registrar.Preprocessor([] (TThis* config) {
        config->RetryAttempts = 100;
        config->RetryTimeout = TDuration::Minutes(3);
    });
}

////////////////////////////////////////////////////////////////////////////////

void TDiscoveryServersConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("rpc_timeout", &TThis::RpcTimeout)
        .Default(TDuration::Seconds(30));
}

////////////////////////////////////////////////////////////////////////////////

void TMulticellManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("master_connection", &TThis::MasterConnection)
        .DefaultNew();
    registrar.Parameter("upstream_sync_delay", &TThis::UpstreamSyncDelay)
        .Default(TDuration::MilliSeconds(10));
}

////////////////////////////////////////////////////////////////////////////////

void TWorldInitializerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("init_retry_period", &TThis::InitRetryPeriod)
        .Default(TDuration::Seconds(3));
    registrar.Parameter("init_transaction_timeout", &TThis::InitTransactionTimeout)
        .Default(TDuration::Seconds(60));
    registrar.Parameter("update_period", &TThis::UpdatePeriod)
        .Default(TDuration::Minutes(5));
    registrar.Parameter("cached_state_update_period", &TThis::CachedStateUpdatePeriod)
        .Default(TDuration::Seconds(1));
}

////////////////////////////////////////////////////////////////////////////////

void TMasterCellDescriptor::Register(TRegistrar registrar)
{
    registrar.Parameter("name", &TThis::Name)
        .Optional();
    registrar.Parameter("roles", &TThis::Roles)
        .Optional();
}

////////////////////////////////////////////////////////////////////////////////

void TMasterCellDirectoryConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("secondary_masters", &TThis::SecondaryMasters)
        .Default();

    registrar.Postprocessor([] (TThis* config) {
        auto originalSize = config->SecondaryMasters.size();
        SortUniqueBy(config->SecondaryMasters, [] (const auto& secondaryMaster) {
            return secondaryMaster->CellId;
        });
        if (originalSize != config->SecondaryMasters.size()) {
            THROW_ERROR_EXCEPTION("Master cell IDs should be unique");
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TTestConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("master_cell_directory_override", &TThis::MasterCellDirectoryOverride)
        .Default();
    registrar.Parameter("frozen_hive_edges", &TThis::FrozenHiveEdges)
        .Default();
    registrar.Parameter("allow_master_cell_with_empty_role", &TThis::AllowMasterCellWithEmptyRole)
        .Default(false);

    registrar.Parameter("allow_master_cell_removal", &TThis::AllowMasterCellRemoval)
        .Default(false);

    registrar.Postprocessor([] (TThis* config) {
        for (const auto& edge : config->FrozenHiveEdges) {
            if (edge.size() != 2) {
                config->FrozenHiveEdges.clear();

                THROW_ERROR_EXCEPTION("Wrong Hive edge format; expected 2 values, but got %v",
                    edge.size());
            }
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicMulticellManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("cell_statistics_gossip_period", &TThis::CellStatisticsGossipPeriod)
        .Default(TDuration::Seconds(1));

    registrar.Parameter("cell_descriptors", &TThis::CellDescriptors)
        .Default();

    registrar.Parameter("remove_secondary_cell_default_roles", &TThis::RemoveSecondaryCellDefaultRoles)
        .Default(true);

    registrar.Parameter("allow_master_cell_role_invariant_check", &TThis::AllowMasterCellRoleInvariantCheck)
        .Default(true);

    registrar.Parameter("sync_hive_clocks_period", &TThis::SyncHiveClocksPeriod)
        .Default(TDuration::Seconds(10));

    registrar.Parameter("max_master_cell_group_count", &TThis::MaxMasterCellGroupCount)
        .GreaterThan(0)
        .Default(10);

    registrar.Parameter("testing", &TThis::Testing)
        .DefaultNew();

    registrar.Postprocessor([] (TThis* config) {
        THashMap<std::string, NObjectServer::TCellTag> nameToCellTag;
        for (auto& [cellTag, descriptor] : config->CellDescriptors) {
            if (!config->Testing->AllowMasterCellWithEmptyRole && descriptor->Roles && None(*descriptor->Roles)) {
                THROW_ERROR_EXCEPTION("Cell %v has no roles",
                    cellTag);
            }

            if (!descriptor->Name) {
                continue;
            }

            const auto& cellName = *descriptor->Name;

            TCellTag cellTagCellName;
            if (TryFromString(cellName, cellTagCellName)) {
                THROW_ERROR_EXCEPTION("Invalid cell name %Qv",
                    cellName);
            }

            auto [it, inserted] = nameToCellTag.emplace(cellName, cellTag);
            if (!inserted) {
                THROW_ERROR_EXCEPTION("Duplicate cell name %Qv for cell tags %v and %v",
                    cellName,
                    cellTag,
                    it->second);
            }
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicResponseKeeperConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("expiration_timeout", &TThis::ExpirationTimeout)
        .Default(TDuration::Minutes(5));

    registrar.Parameter("max_response_count_per_eviction_pass", &TThis::MaxResponseCountPerEvictionPass)
        .Default(50'000);

    registrar.Parameter("eviction_period", &TThis::EvictionPeriod)
        .Default(TDuration::Seconds(10));

    registrar.Parameter("max_responses_space", &TThis::MaxResponsesSpace)
        .Default(5_GB);
}

////////////////////////////////////////////////////////////////////////////////

void TCellMasterBootstrapConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("expected_localhost_name", &TThis::ExpectedLocalHostName)
        .Default();
    registrar.Parameter("networks", &TThis::Networks)
        .Default(NNodeTrackerClient::DefaultNetworkPreferences);
    registrar.Parameter("primary_master", &TThis::PrimaryMaster)
        .Default();
    registrar.Parameter("secondary_masters", &TThis::SecondaryMasters)
        .Default();
    registrar.Parameter("election_manager", &TThis::ElectionManager)
        .DefaultNew();
    registrar.Parameter("changelogs", &TThis::Changelogs);
    registrar.Parameter("snapshots", &TThis::Snapshots);
    registrar.Parameter("hydra_manager", &TThis::HydraManager)
        .DefaultNew();
    registrar.Parameter("dry_run", &TThis::DryRun)
        .DefaultNew();
    registrar.Parameter("cell_directory", &TThis::CellDirectory)
        .DefaultNew();
    registrar.Parameter("cell_directory_synchronizer", &TThis::CellDirectorySynchronizer)
        .DefaultNew();
    registrar.Parameter("hive_manager", &TThis::HiveManager)
        .DefaultNew();
    registrar.Parameter("node_tracker", &TThis::NodeTracker)
        .DefaultNew();
    registrar.Parameter("chunk_manager", &TThis::ChunkManager)
        .DefaultNew();
    registrar.Parameter("object_service", &TThis::ObjectService)
        .DefaultNew();
    registrar.Parameter("replicated_table_tracker", &TThis::ReplicatedTableTracker)
        .DefaultNew();
    registrar.Parameter("enable_timestamp_manager", &TThis::EnableTimestampManager)
        .Default(true);
    registrar.Parameter("timestamp_manager", &TThis::TimestampManager)
        .DefaultNew();
    registrar.Parameter("clock_cluster_tag", &TThis::ClockClusterTag)
        .Default(InvalidCellTag);
    registrar.Parameter("timestamp_provider", &TThis::TimestampProvider);
    registrar.Parameter("discovery_server", &TThis::DiscoveryServer)
        .Default();
    registrar.Parameter("lease_manager", &TThis::LeaseManager)
        .DefaultNew();
    registrar.Parameter("transaction_supervisor", &TThis::TransactionSupervisor)
        .DefaultNew();
    registrar.Parameter("multicell_manager", &TThis::MulticellManager)
        .DefaultNew();
    registrar.Parameter("world_initializer", &TThis::WorldInitializer)
        .DefaultNew();
    registrar.Parameter("security_manager", &TThis::SecurityManager)
        .DefaultNew();
    registrar.Parameter("table_manager", &TThis::TableManager)
        .DefaultNew();
    registrar.Parameter("transaction_lease_tracker", &TThis::TransactionLeaseTracker)
        .DefaultNew();
    registrar.Parameter("enable_provision_lock", &TThis::EnableProvisionLock)
        .Default(true);
    registrar.Parameter("bus_client", &TThis::BusClient)
        .DefaultNew();
    registrar.Parameter("cypress_annotations", &TThis::CypressAnnotations)
        .Default(BuildYsonNodeFluently()
            .BeginMap()
            .EndMap()
        ->AsMap());
    registrar.Parameter("abort_on_unrecognized_options", &TThis::AbortOnUnrecognizedOptions)
        .Default(false);
    registrar.Parameter("expose_testing_facilities", &TThis::ExposeTestingFacilities)
        .Default(false);
    registrar.Parameter("disable_node_connections", &TThis::DisableNodeConnections)
        .Default(false);

    registrar.Postprocessor([] (TThis* config) {
        if (config->SecondaryMasters.size() > MaxSecondaryMasterCells) {
            THROW_ERROR_EXCEPTION("Too many secondary master cells");
        }

        auto cellId = config->PrimaryMaster->CellId;
        auto primaryCellTag = CellTagFromId(config->PrimaryMaster->CellId);
        THashSet<TCellTag> cellTags = {primaryCellTag};
        for (const auto& cellConfig : config->SecondaryMasters) {
            if (ReplaceCellTagInId(cellConfig->CellId, primaryCellTag) != cellId) {
                THROW_ERROR_EXCEPTION("Invalid cell id %v specified for secondary master in server configuration",
                    cellConfig->CellId);
            }
            auto cellTag = CellTagFromId(cellConfig->CellId);
            if (!cellTags.insert(cellTag).second) {
                THROW_ERROR_EXCEPTION("Duplicate cell tag %v in server configuration",
                    cellTag);
            }
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TCellMasterProgramConfig::Register(TRegistrar /*registrar*/)
{ }

void TweakConfigForDryRun(TCellMasterProgramConfigPtr config, bool skipTvmServiceEnvValidation)
{
    config->EnablePortoResourceTracker = false;
    config->DryRun->EnableDryRun = true;
    config->DryRun->EnableHostNameValidation = false;

    auto addressResolverConfig = config->GetSingletonConfig<NNet::TAddressResolverConfig>();
    if (!addressResolverConfig->LocalHostNameOverride) {
        addressResolverConfig->LocalHostNameOverride = config->ExpectedLocalHostName;
    }

    auto loggingConfig = config->GetSingletonConfig<NLogging::TLogManagerConfig>();
    loggingConfig->ShutdownGraceTimeout = TDuration::Seconds(10);

    config->Snapshots->Path = NFS::GetDirectoryName(".");
    config->Snapshots->CleanTemporaryFilesOnStoreInitialize = false;

    if (skipTvmServiceEnvValidation) {
        auto authManagerConfig = config->GetSingletonConfig<NAuth::TNativeAuthenticationManagerConfig>();
        authManagerConfig->EnableValidation = false;
        authManagerConfig->EnableSubmission = false;
        authManagerConfig->TvmService = nullptr;

        auto jaegerTracerConfig = config->GetSingletonConfig<NTracing::TJaegerTracerConfig>();
        jaegerTracerConfig->TvmService = nullptr;
    }
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicCellMasterConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("mutation_time_commit_period", &TThis::MutationTimeCommitPeriod)
        .Default(TDuration::Minutes(10));

    registrar.Parameter("alert_update_period", &TThis::AlertUpdatePeriod)
        .Default(TDuration::Seconds(30));

    registrar.Parameter("suppressed_messages", &TThis::SuppressedAlerts)
        .Optional();

    registrar.Parameter("hive_profiling_period", &TThis::HiveProfilingPeriod)
        .Default(DefaultHiveProfilingPeriod);

    registrar.Parameter("automaton_thread_bucket_weights", &TThis::AutomatonThreadBucketWeights)
        .Default();

    registrar.Parameter("expected_mutation_commit_duration", &TThis::ExpectedMutationCommitDuration)
        .Default(TDuration::Seconds(10));

    // COMPAT(koloshmet)
    registrar.Parameter("create_virtual_chunks_sample_maps", &TThis::CreateVirtualChunksSampleMaps)
        .Default(true);

    registrar.Parameter("response_keeper", &TThis::ResponseKeeper)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicQueueAgentServerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("default_queue_agent_stage", &TThis::DefaultQueueAgentStage)
        .Default(NQueueClient::ProductionStage);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicClusterConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable_safe_mode", &TThis::EnableSafeMode)
        .Default(false);
    registrar.Parameter("enable_descending_sort_order", &TThis::EnableDescendingSortOrder)
        .Default(true);
    registrar.Parameter("enable_descending_sort_order_dynamic", &TThis::EnableDescendingSortOrderDynamic)
        .Default(false);
    registrar.Parameter("enable_aggregate_state_type", &TThis::EnableAggregateStateType)
        .Default(false);

    // Column renaming and removal.
    registrar.Parameter("enable_table_column_renaming", &TThis::EnableTableColumnRenaming)
        .Default(false);
    registrar.Parameter("enable_dynamic_table_column_renaming", &TThis::EnableDynamicTableColumnRenaming)
        .Default(false);
    registrar.Parameter("enable_static_table_drop_column", &TThis::EnableStaticTableDropColumn)
        .Default(false);
    registrar.Parameter("enable_dynamic_table_drop_column", &TThis::EnableDynamicTableDropColumn)
        .Default(false);

    // Struct field renaming and removal.
    registrar.Parameter("enable_struct_field_renaming", &TThis::EnableStructFieldRenaming)
        .Default(false);
    registrar.Parameter("enable_struct_field_removal", &TThis::EnableStructFieldRemoval)
        .Default(false);
    registrar.Parameter(
        "enable_static_table_struct_field_renaming",
        &TThis::EnableStaticTableStructFieldRenaming)
        .Default(false);
    registrar.Parameter(
        "enable_dynamic_table_struct_field_renaming",
        &TThis::EnableDynamicTableStructFieldRenaming)
        .Default(false);
    registrar.Parameter(
        "enable_static_table_struct_field_removal",
        &TThis::EnableStaticTableStructFieldRemoval)
        .Default(false);
    registrar.Parameter(
        "enable_dynamic_table_struct_field_removal",
        &TThis::EnableDynamicTableStructFieldRemoval)
        .Default(false);

    registrar.Parameter("enable_secondary_index_copy", &TThis::EnableSecondaryIndexCopy)
        .Default(true);
    registrar.Parameter("allow_alter_key_column_to_any", &TThis::AllowAlterKeyColumnToAny)
        .Default(false);

    registrar.Parameter("plugin_manager", &TThis::PluginManager)
        .DefaultNew();

    registrar.Parameter("chunk_manager", &TThis::ChunkManager)
        .DefaultNew();
    registrar.Parameter("cell_manager", &TThis::CellManager)
        .DefaultNew();
    registrar.Parameter("table_manager", &TThis::TableManager)
        .DefaultNew();
    registrar.Parameter("tablet_manager", &TThis::TabletManager)
        .DefaultNew();
    registrar.Parameter("chaos_manager", &TThis::ChaosManager)
        .DefaultNew();
    registrar.Parameter("node_tracker", &TThis::NodeTracker)
        .DefaultNew();
    registrar.Parameter("object_manager", &TThis::ObjectManager)
        .DefaultNew();
    registrar.Parameter("security_manager", &TThis::SecurityManager)
        .DefaultNew();
    registrar.Parameter("cypress_manager", &TThis::CypressManager)
        .DefaultNew();
    registrar.Parameter("multicell_manager", &TThis::MulticellManager)
        .DefaultNew();
    registrar.Parameter("transaction_manager", &TThis::TransactionManager)
        .DefaultNew();
    registrar.Parameter("scheduler_pool_manager", &TThis::SchedulerPoolManager)
        .DefaultNew();
    registrar.Parameter("sequoia_manager", &TThis::SequoiaManager)
        .DefaultNew();
    registrar.Parameter("ground_update_queue_manager", &TThis::GroundUpdateQueueManager)
        .DefaultNew();
    registrar.Parameter("cypress_proxy_tracker", &TThis::CypressProxyTracker)
        .DefaultNew();
    registrar.Parameter("cell_master", &TThis::CellMaster)
        .DefaultNew();
    registrar.Parameter("object_service", &TThis::ObjectService)
        .DefaultNew();
    registrar.Parameter("chunk_service", &TThis::ChunkService)
        .DefaultNew();
    registrar.Parameter("incumbent_manager", &TThis::IncumbentManager)
        .DefaultNew();
    registrar.Parameter("queue_agent_server", &TThis::QueueAgentServer)
        .DefaultNew();
    registrar.Parameter("hydra_manager", &TThis::HydraManager)
        .DefaultNew();
    registrar.Parameter("solomon_exporter", &TThis::SolomonExporter)
        .DefaultNew();

    registrar.Postprocessor([] (TThis* config) {
        if (config->EnableDescendingSortOrderDynamic && !config->EnableDescendingSortOrder) {
            THROW_ERROR_EXCEPTION(
                "Setting enable_descending_sort_order_dynamic requires "
                "enable_descending_sort_order to be set");
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCellMaster
