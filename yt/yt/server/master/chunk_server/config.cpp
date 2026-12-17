#include "config.h"

#include "helpers.h"

#include <yt/yt/ytlib/sequoia_client/helpers.h>

#include <yt/yt/client/job_tracker_client/helpers.h>

#include <yt/yt/core/concurrency/config.h>

#include <library/cpp/yt/error/error_code.h>

namespace NYT::NChunkServer {

using namespace NSequoiaClient;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

void TChunkManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("max_replication_factor", &TThis::MaxReplicationFactor)
        .GreaterThanOrEqual(NChunkClient::DefaultReplicationFactor)
        .Default(NChunkClient::MaxReplicationFactor);
    registrar.Parameter("max_replicas_per_rack", &TThis::MaxReplicasPerRack)
        .GreaterThan(0)
        .Default(std::numeric_limits<int>::max());
    registrar.Parameter("max_regular_replicas_per_rack", &TThis::MaxRegularReplicasPerRack)
        .GreaterThan(0)
        .Default(std::numeric_limits<int>::max());
    registrar.Parameter("max_journal_replicas_per_rack", &TThis::MaxJournalReplicasPerRack)
        .GreaterThan(0)
        .Default(std::numeric_limits<int>::max());
    registrar.Parameter("max_erasure_replicas_per_rack", &TThis::MaxErasureReplicasPerRack)
        .GreaterThan(0)
        .Default(std::numeric_limits<int>::max());
    registrar.Parameter("max_erasure_journal_replicas_per_rack", &TThis::MaxErasureJournalReplicasPerRack)
        .GreaterThan(0)
        .Default(std::numeric_limits<int>::max());

    registrar.Parameter("allow_multiple_erasure_parts_per_node", &TThis::AllowMultipleErasurePartsPerNode)
        .Default(false);

    registrar.Parameter("repair_queue_balancer_weight_decay_interval", &TThis::RepairQueueBalancerWeightDecayInterval)
        .GreaterThan(TDuration::Zero())
        .Default(TDuration::Seconds(60));
    registrar.Parameter("repair_queue_balancer_weight_decay_factor", &TThis::RepairQueueBalancerWeightDecayFactor)
        .Default(0.5);

    registrar.Postprocessor([] (TThis* config) {
        if (config->MaxReplicationFactor < MinVitalReplicationFactor) {
            THROW_ERROR_EXCEPTION(
                "\"max_replication_factor\" must be at least %v",
                MinVitalReplicationFactor)
                .With("max_replication_factor", config->MaxReplicationFactor)
                .With("min_vital_replication_factor", MinVitalReplicationFactor);
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TDomesticMediumConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("max_replication_factor", &TThis::MaxReplicationFactor)
        .GreaterThanOrEqual(NChunkClient::DefaultReplicationFactor)
        .Default(NChunkClient::MaxReplicationFactor);
    registrar.Parameter("max_replicas_per_rack", &TThis::MaxReplicasPerRack)
        .GreaterThanOrEqual(0)
        .Default(std::numeric_limits<int>::max());
    registrar.Parameter("max_regular_replicas_per_rack", &TThis::MaxRegularReplicasPerRack)
        .GreaterThanOrEqual(0)
        .Default(std::numeric_limits<int>::max());
    registrar.Parameter("max_journal_replicas_per_rack", &TThis::MaxJournalReplicasPerRack)
        .GreaterThanOrEqual(0)
        .Default(std::numeric_limits<int>::max());
    registrar.Parameter("max_erasure_replicas_per_rack", &TThis::MaxErasureReplicasPerRack)
        .GreaterThanOrEqual(0)
        .Default(std::numeric_limits<int>::max());
    registrar.Parameter("max_erasure_journal_replicas_per_rack", &TThis::MaxErasureJournalReplicasPerRack)
        .GreaterThanOrEqual(0)
        .Default(std::numeric_limits<int>::max());
    registrar.Parameter("storage_data_centers", &TThis::StorageDataCenters)
        .Default()
        .DontSerializeDefault();
    registrar.Parameter("banned_storage_data_centers", &TThis::BannedStorageDataCenters)
        .Default()
        .DontSerializeDefault();
    registrar.Parameter("prefer_local_host_for_dynamic_tables", &TThis::PreferLocalHostForDynamicTables)
        .Default(true);

    registrar.Postprocessor([] (TThis* config) {
        if (config->MaxReplicationFactor < MinVitalReplicationFactor) {
            THROW_ERROR_EXCEPTION(
                "\"max_replication_factor\" must be at least %v",
                MinVitalReplicationFactor)
                .With("max_replication_factor", config->MaxReplicationFactor)
                .With("min_vital_replication_factor", MinVitalReplicationFactor);
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TS3MediumConfig::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void TDynamicChunkMergerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(false);

    registrar.Parameter("max_chunk_count", &TThis::MaxChunkCount)
        .GreaterThan(1)
        .Default(20);
    registrar.Parameter("min_chunk_count", &TThis::MinChunkCount)
        .GreaterThan(1)
        .Default(2);
    registrar.Parameter("min_shallow_merge_chunk_count", &TThis::MinShallowMergeChunkCount)
        .GreaterThan(1)
        .Default(5);

    registrar.Parameter("max_row_count", &TThis::MaxRowCount)
        .GreaterThan(0)
        .Default(1000000);
    registrar.Parameter("max_data_weight", &TThis::MaxDataWeight)
        .GreaterThan(0)
        .Default(1_GB);
    registrar.Parameter("max_uncompressed_data_size", &TThis::MaxUncompressedDataSize)
        .GreaterThan(0)
        .Default(2_GB);
    registrar.Parameter("max_compressed_data_size", &TThis::MaxCompressedDataSize)
        .GreaterThan(0)
        .Default(512_MB);
    registrar.Parameter("max_input_chunk_data_weight", &TThis::MaxInputChunkDataWeight)
        .GreaterThan(0)
        .Default(512_MB);

    registrar.Parameter("max_block_count", &TThis::MaxBlockCount)
        .GreaterThan(0)
        .Default(250);
    registrar.Parameter("max_jobs_per_chunk_list", &TThis::MaxJobsPerChunkList)
        .GreaterThan(0)
        .Default(50);

    registrar.Parameter("max_chunk_list_count_per_merge_session", &TThis::MaxChunkListCountPerMergeSession)
        .GreaterThan(0)
        .Default(100);

    registrar.Parameter("schedule_period", &TThis::SchedulePeriod)
        .Default(TDuration::Seconds(1));
    registrar.Parameter("create_chunks_period", &TThis::CreateChunksPeriod)
        .Default(TDuration::Seconds(1));
    registrar.Parameter("transaction_update_period", &TThis::TransactionUpdatePeriod)
        .Default(TDuration::Minutes(10));
    registrar.Parameter("session_finalization_period", &TThis::SessionFinalizationPeriod)
        .Default(TDuration::Seconds(10));
    registrar.Parameter("schedule_chunk_replace_period", &TThis::ScheduleChunkReplacePeriod)
        .Default(TDuration::Seconds(1));

    registrar.Parameter("create_chunks_batch_size", &TThis::CreateChunksBatchSize)
        .GreaterThan(0)
        .Default(100);
    registrar.Parameter("session_finalization_batch_size", &TThis::SessionFinalizationBatchSize)
        .GreaterThan(0)
        .Default(100);

    registrar.Parameter("queue_size_limit", &TThis::QueueSizeLimit)
        .GreaterThan(0)
        .Default(100'000);
    registrar.Parameter("max_running_job_count", &TThis::MaxRunningJobCount)
        .GreaterThan(1)
        .Default(100'000);

    registrar.Parameter("shallow_merge_validation_probability", &TThis::ShallowMergeValidationProbability)
        .Default(0);

    registrar.Parameter("enable_chunk_meta_extensions_validation", &TThis::EnableChunkMetaExtensionsValidation)
        .Default(true);

    registrar.Parameter("reschedule_merge_on_success", &TThis::RescheduleMergeOnSuccess)
        .Default(false);

    registrar.Parameter("max_nodes_being_merged", &TThis::MaxNodesBeingMerged)
        .Default(1'000'000);

    registrar.Parameter("max_chunk_lists_with_chunks_being_replaced", &TThis::MaxChunkListsWithChunksBeingReplaced)
        .Default(100);

    registrar.Parameter("max_allowed_backoff_reschedulings_per_table", &TThis::MaxAllowedBackoffReschedulingsPerSession)
        .Default(30);

    registrar.Parameter("max_chunks_per_iteration", &TThis::MaxChunksPerIteration)
        .Default();

    registrar.Parameter("delay_between_iterations", &TThis::DelayBetweenIterations)
        .Default();

    registrar.Parameter("max_chunk_meta_size", &TThis::MaxChunkMetaSize)
        .Default(15000);

    registrar.Parameter("allow_setting_chunk_merger_mode", &TThis::AllowSettingChunkMergerMode)
        .Default(false);

    registrar.Parameter("min_backoff_period", &TThis::MinBackoffPeriod)
        .Default(TDuration::MilliSeconds(100));
    registrar.Parameter("max_backoff_period", &TThis::MaxBackoffPeriod)
        .Default(TDuration::Hours(2));

    registrar.Parameter("tweak_traversal_info_after_rebalance", &TThis::TweakTraversalInfoAfterRebalance)
        .Default(true);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicMasterCellChunkStatisticsCollectorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("max_chunks_per_scan", &TThis::MaxChunksPerScan)
        .Default(500);
    registrar.Parameter("chunk_scan_period", &TThis::ChunkScanPeriod)
        .Default(TDuration::Minutes(1));

    registrar.Parameter("creation_time_histogram_bucket_bounds", &TThis::CreationTimeHistogramBucketBounds)
        .Default(GenerateChunkCreationTimeHistogramBucketBounds(TInstant::ParseIso8601("2023-02-15 00:00:00Z")));

    registrar.Postprocessor([] (TThis* config) {
        THROW_ERROR_EXCEPTION_IF(config->CreationTimeHistogramBucketBounds.empty(),
            "\"creation_time_histogram_bucket_bounds\" cannot be empty");

        if (std::ssize(config->CreationTimeHistogramBucketBounds) > MaxChunkCreationTimeHistogramBuckets) {
            THROW_ERROR_EXCEPTION("\"creation_time_histogram_bucket_bounds\" is too large")
                .With("size", std::ssize(config->CreationTimeHistogramBucketBounds))
                .With("limit", MaxChunkCreationTimeHistogramBuckets);
        }

        Sort(config->CreationTimeHistogramBucketBounds);
    });
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicChunkReincarnatorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(false);
    registrar.Parameter("chunk_scan_period", &TThis::ChunkScanPeriod)
        .Default(TDuration::Minutes(3));
    registrar.Parameter("max_chunks_per_scan", &TThis::MaxChunksPerScan)
        .GreaterThanOrEqual(0)
        .Default(50);
    registrar.Parameter("max_visited_chunk_ancestors_per_chunk", &TThis::MaxVisitedChunkAncestorsPerChunk)
        .GreaterThan(0)
        .Default(1000);

    registrar.Parameter("min_allowed_creation_time", &TThis::MinAllowedCreationTime)
        .Default(TInstant::FromValue(0));

    registrar.Parameter("max_running_job_count", &TThis::MaxRunningJobCount)
        .GreaterThanOrEqual(1)
        .Default(300);

    registrar.Parameter("replaced_chunk_batch_size", &TThis::ReplacedChunkBatchSize)
        .GreaterThanOrEqual(1)
        .Default(30);

    registrar.Parameter("transaction_update_period", &TThis::TransactionUpdatePeriod)
        .Default(TDuration::Minutes(5));

    registrar.Parameter("max_failed_jobs", &TThis::MaxFailedJobs)
        .GreaterThanOrEqual(0)
        .Default(10);

    registrar.Parameter("max_tracked_chunks", &TThis::MaxTrackedChunks)
        .GreaterThanOrEqual(0)
        .Default(400);

    registrar.Parameter("multicell_reincarnation_transaction_timeout", &TThis::MulticellReincarnationTransactionTimeout)
        .Default(TDuration::Hours(1));

    registrar.Parameter("ignore_account_settings", &TThis::IgnoreAccountSettings)
        .Default(false);

    registrar.Parameter("enable_verbose_logging", &TThis::EnableVerboseLogging)
        .Default(false);

    registrar.Parameter("forced_underfilled_batch_replacement_period", &TThis::ForcedUnderfilledBatchReplacementPeriod)
        .Default(TDuration::Minutes(5));

    registrar.Parameter("skip_versioned_chunks", &TThis::SkipVersionedChunks)
        .Default(false);
}

bool TDynamicChunkReincarnatorConfig::ShouldRescheduleAfterChange(
    const TDynamicChunkReincarnatorConfig& that) const noexcept
{
    return
        MinAllowedCreationTime != that.MinAllowedCreationTime ||
        MaxVisitedChunkAncestorsPerChunk != that.MaxVisitedChunkAncestorsPerChunk ||
        IgnoreAccountSettings != that.IgnoreAccountSettings ||
        SkipVersionedChunks != that.SkipVersionedChunks;
}

////////////////////////////////////////////////////////////////////////////////

void TDanglingLocationCleanerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(true);
    registrar.Parameter("cleanup_period", &TThis::CleanupPeriod)
        .Default(TDuration::Seconds(60));
    registrar.Parameter("expiration_timeout", &TThis::ExpirationTimeout)
        .Default(TDuration::Days(30));
    registrar.Parameter("max_locations_to_clean_per_iteration", &TThis::MaxLocationsToCleanPerIteration)
        .Default(TThis::DefaultMaxLocationsToCleanPerIteration)
        .GreaterThan(0);
    // COMPAT(koloshmet)
    registrar.Parameter("default_last_seen_time", &TThis::DefaultLastSeenTime)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicDataNodeTrackerTestingConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("full_heartbeat_delay", &TThis::FullHeartbeatDelay)
        .Optional();
    registrar.Parameter("suppress_registration_revision_validation", &TThis::SuppressRegistrationRevisionValidation)
        .Default(false);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicDataNodeTrackerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("max_concurrent_chunk_replicas_during_full_heartbeat", &TThis::MaxConcurrentChunkReplicasDuringFullHeartbeat)
        .Default(5'000'000)
        .GreaterThan(0);
    registrar.Parameter("max_concurrent_chunk_replicas_during_incremental_heartbeat", &TThis::MaxConcurrentChunkReplicasDuringIncrementalHeartbeat)
        .Default(5'000)
        .GreaterThan(0);
    registrar.Parameter("max_concurrent_full_heartbeats", &TThis::MaxConcurrentFullHeartbeats)
        .Default(1);
    registrar.Parameter("max_concurrent_location_full_heartbeats", &TThis::MaxConcurrentLocationFullHeartbeats)
        .Default(20);
    registrar.Parameter("max_concurrent_incremental_heartbeats", &TThis::MaxConcurrentIncrementalHeartbeats)
        .Default(10);
    registrar.Parameter("dangling_location_cleaner", &TThis::DanglingLocationCleaner)
        .DefaultNew();
    registrar.Parameter("enable_per_location_full_heartbeats", &TThis::EnablePerLocationFullHeartbeats)
        .Default(false);
    registrar.Parameter("enable_validation_full_heartbeats", &TThis::EnableValidationFullHeartbeats)
        .Default(false);
    registrar.Parameter("validation_full_heartbeat_period", &TThis::ValidationFullHeartbeatPeriod)
        .Default(TDuration::Days(1));
    registrar.Parameter("validation_full_heartbeat_splay", &TThis::ValidationFullHeartbeatSplay)
        .Default(TDuration::Hours(4));
    registrar.Parameter("validate_sequoia_replicas", &TThis::ValidateSequoiaReplicas)
        .Default(false)
        .DontSerializeDefault();
    registrar.Parameter("validate_master_replicas", &TThis::ValidateMasterReplicas)
        .Default(true)
        .DontSerializeDefault();
    registrar.Parameter("ignore_replicas_with_changed_state_during_validation", &TThis::IgnoreReplicasWithChangedStateDuringValidation)
        .Default(true);
    registrar.Parameter("enable_chunk_replicas_throttling_in_heartbeats", &TThis::EnableChunkReplicasThrottlingInHeartbeats)
        .Default(false);
    registrar.Parameter("flush_batched_incremental_heartbeats_on_throttling", &TThis::FlushBatchedIncrementalHeartbeatsOnThrottling)
        .Default(false);
    registrar.Parameter("enable_location_indexes_in_data_node_heartbeats", &TThis::EnableLocationIndexesInDataNodeHeartbeats)
        .Default(false);
    registrar.Parameter("send_full_medium_directory_to_nodes", &TThis::SendFullMediumDirectoryToNodes)
        .Default(false);
    registrar.Parameter("use_location_indexes_in_sequoia_chunk_confirmation", &TThis::UseLocationIndexesInSequoiaChunkConfirmation)
        .Alias("enable_location_indexes_in_chunk_confirmation")
        .Default(false);
    registrar.Parameter("use_location_indexes_to_search_location_on_confirmation", &TThis::UseLocationIndexesToSearchLocationOnConfirmation)
        .Default(false);
    registrar.Parameter("check_location_convergence_by_index_and_uuid_on_confirmation", &TThis::CheckLocationConvergenceByIndexAndUuidOnConfirmation)
        .Default(false);
    registrar.Parameter("verify_all_locations_are_reported_in_full_heartbeats", &TThis::VerifyAllLocationsAreReportedInFullHeartbeats)
        .Default(false);

    registrar.Parameter("reject_simultaneous_full_heartbeats", &TThis::RejectSimultaneousFullHeartbeats)
        .Default(true)
        .DontSerializeDefault();
    registrar.Parameter("reject_simultaneous_incremental_heartbeats", &TThis::RejectSimultaneousIncrementalHeartbeats)
        .Default(true)
        .DontSerializeDefault();
    registrar.Parameter("enable_registration_revision_validation", &TThis::EnableRegistrationRevisionValidation)
        .Default(false);

    registrar.Parameter("expected_data_node_heartbeat_duration", &TThis::ExpectedDataNodeHeartbeatDuration)
        .Default(TDuration::Seconds(5));

    registrar.Parameter("testing", &TThis::Testing)
        .DefaultNew();

    registrar.Postprocessor([] (TThis* config) {
        if (!config->EnableLocationIndexesInDataNodeHeartbeats) {
            if (config->UseLocationIndexesInSequoiaChunkConfirmation) {
                THROW_ERROR_EXCEPTION("Location indices in chunk confirmation requires location indices in data node heartbeats to be enabled");
            }
            if (config->UseLocationIndexesToSearchLocationOnConfirmation) {
                THROW_ERROR_EXCEPTION("Usage of location indices to search location in chunk confirmation requires location indices in data node heartbeats to be enabled");
            }

            if (config->CheckLocationConvergenceByIndexAndUuidOnConfirmation) {
                THROW_ERROR_EXCEPTION("Location convergence by index and uuid check in chunk confirmation requires location indices in data node heartbeats to be enabled");
            }
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

using TChunkTreeBalancerSettingsPtr = TIntrusivePtr<TChunkTreeBalancerSettings>;

void TChunkTreeBalancerSettings::RegisterParameters(
    TRegistrar registrar,
    int maxChunkTreeRank,
    int minChunkListSize,
    int maxChunkListSize,
    double minChunkListToChunkRatio)
{
    registrar.Parameter("max_chunk_tree_rank", &TThis::MaxChunkTreeRank)
        .GreaterThan(0)
        .Default(maxChunkTreeRank);
    registrar.Parameter("min_chunk_list_size", &TThis::MinChunkListSize)
        .GreaterThan(0)
        .Default(minChunkListSize);
    registrar.Parameter("max_chunk_list_size", &TThis::MaxChunkListSize)
        .GreaterThan(0)
        .Default(maxChunkListSize);
    registrar.Parameter("min_chunk_list_to_chunk_ratio", &TThis::MinChunkListToChunkRatio)
        .GreaterThan(0)
        .Default(minChunkListToChunkRatio);
}

void TStrictChunkTreeBalancerSettings::Register(TRegistrar registrar)
{
    RegisterParameters(registrar, 32, 1024, 2048, 0.01);
}

void TPermissiveChunkTreeBalancerSettings::Register(TRegistrar registrar)
{
    RegisterParameters(registrar, 64, 1024, 4096, 0.05);
}

TChunkTreeBalancerSettingsPtr TDynamicChunkTreeBalancerConfig::GetSettingsForMode(EChunkTreeBalancerMode mode)
{
    switch (mode) {
        case EChunkTreeBalancerMode::Permissive:
            return PermissiveSettings;
        case EChunkTreeBalancerMode::Strict:
            return StrictSettings;
    }
}

void TDynamicChunkTreeBalancerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("strict", &TThis::StrictSettings)
        .DefaultCtor([] { return New<TStrictChunkTreeBalancerSettings>(); });

    registrar.Parameter("permissive", &TThis::PermissiveSettings)
        .DefaultCtor([] { return New<TPermissiveChunkTreeBalancerSettings>(); });
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicAllyReplicaManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("max_replica_announcements_per_heartbeat", &TThis::MaxReplicaAnnouncementsPerHeartbeat)
        .GreaterThan(0)
        .Default(50'000);

    registrar.Parameter("underreplicated_chunk_announcement_request_delay", &TThis::UnderreplicatedChunkAnnouncementRequestDelay)
        .Default(TDuration::Seconds(60));

    registrar.Parameter("safe_online_node_count", &TThis::SafeOnlineNodeCount)
        .GreaterThanOrEqual(0)
        .Default();

    registrar.Parameter("safe_lost_chunk_count", &TThis::SafeLostChunkCount)
        .GreaterThanOrEqual(0)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicSequoiaChunkReplicasConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(false);

    registrar.Parameter("blob_chunk_replicas", &TThis::BlobReplicasStoreConfig)
        .Default(); // COMPAT(grphil): Change to DefaultNew after migration is finished.

    registrar.Parameter("journal_chunk_replicas", &TThis::JournalReplicasStoreConfig)
        .DefaultNew();

    registrar.Parameter("removal_period", &TThis::RemovalPeriod)
        .Default(TDuration::Seconds(1));

    registrar.Parameter("removal_batch_size", &TThis::RemovalBatchSize)
        .Default(1000);

    registrar.Parameter("confirm_period", &TThis::ConfirmPeriod)
        .Default(TDuration::MilliSeconds(500))
        .DontSerializeDefault();

    registrar.Parameter("confirm_batch_size", &TThis::ConfirmBatchSize)
        .Default(5000)
        .DontSerializeDefault();

    registrar.Parameter("batch_incremental_heartbeat", &TThis::BatchIncrementalHeartbeat)
        .Default(false);

    registrar.Parameter("batch_incremental_heartbeat_period", &TThis::BatchIncrementalHeartbeatPeriod)
        .Default(TDuration::Seconds(1));

    registrar.Parameter("max_requests_in_incremental_heartbeat_batch", &TThis::MaxRequestsInIncrementalHeartbeatBatch)
        .Default(5);

    registrar.Parameter("max_replicas_in_incremental_heartbeat_batch", &TThis::MaxReplicasInIncrementalHeartbeatBatch)
        .Default(3000);

    // COMPAT(grphil).
    registrar.Parameter("compat_replicas_percentage", &TThis::CompatReplicasPercentage)
        .Default(0)
        .InRange(0, 100)
        .Alias("replicas_percentage");

    // COMPAT(grphil).
    registrar.Parameter("compat_fetch_replicas_from_sequoia", &TThis::CompatFetchReplicasFromSequoia)
        .Default(false)
        .Alias("fetch_replicas_from_sequoia");

    // COMPAT(grphil).
    registrar.Parameter("compat_store_sequoia_replicas_on_master", &TThis::CompatStoreSequoiaReplicasOnMaster)
        .Default(true)
        .Alias("store_sequoia_replicas_on_master");

    // COMPAT(grphil).
    registrar.Parameter("compat_process_removed_sequoia_replicas_on_master", &TThis::CompatProcessRemovedSequoiaReplicasOnMaster)
        .Default(true)
        .Alias("processed_removed_sequoia_replicas_on_master");

    registrar.Parameter("enable_chunk_purgatory", &TThis::EnableChunkPurgatory)
        .Default(true);

    registrar.Parameter("enable_sequoia_chunk_refresh", &TThis::EnableSequoiaChunkRefresh)
        .Default(false);

    registrar.Parameter("sequoia_chunk_refresh_period", &TThis::SequoiaChunkRefreshPeriod)
        .Default(TDuration::Seconds(10));

    registrar.Parameter("sequoia_chunk_count_to_fetch_from_refresh_queue", &TThis::SequoiaChunkCountToFetchFromRefreshQueue)
        .Default(1'000);

    registrar.Parameter("max_unsuccessful_sequoia_chunk_refresh_iterations", &TThis::MaxUnsuccessfulSequoiaChunkRefreshIterations)
        .Default(10);

    registrar.Parameter("use_location_replacement_for_location_full_heartbeat", &TThis::UseLocationReplacementForLocationFullHeartbeat)
        .Default(false);

    registrar.Parameter("clear_master_request", &TThis::CompatClearMasterRequest)
        .Default(true);

    registrar.Parameter("retriable_error_codes", &TThis::RetriableErrorCodes)
        .Default(std::vector<TErrorCode>(std::begin(RetriableSequoiaErrorCodes), std::end(RetriableSequoiaErrorCodes)));

    // COMPAT(grphil).
    registrar.Parameter("compat_validate_sequoia_replicas_fetch", &TThis::CompatValidateSequoiaReplicasFetch)
        .Default(false)
        .Alias("validate_sequoia_replicas_fetch");

    // COMPAT(grphil).
    registrar.Parameter("compat_allow_extra_master_replicas_during_validation", &TThis::CompatAllowExtraMasterReplicasDuringValidation)
        .Default(true)
        .Alias("allow_extra_master_replicas_during_validation");

    registrar.Parameter("batch_chunk_confirmation", &TThis::BatchChunkConfirmation)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("enable_global_sequoia_chunk_refresh", &TThis::EnableGlobalSequoiaChunkRefresh)
        .Default(true);

    registrar.Parameter("global_sequoia_chunk_refresh_period", &TThis::GlobalSequoiaChunkRefreshPeriod)
        .Default(TDuration::Seconds(1));

    registrar.Parameter("global_sequoia_chunk_refresh_batch_size", &TThis::GlobalSequoiaChunkRefreshBatchSize)
        .Default(100'000);

    registrar.Parameter("max_unsuccessful_global_sequoia_chunk_refresh_iterations", &TThis::MaxUnsuccessfulGlobalSequoiaChunkRefreshIterations)
        .Default(10);

    registrar.Parameter("fix_sequoia_replicas_if_replica_validation_failed", &TThis::FixSequoiaReplicasIfReplicaValidationFailed)
        .Default(false);

    registrar.Parameter("enable_location_refresh", &TThis::EnableLocationRefresh)
        .Default(false);

    registrar.Parameter("location_refresh_period", &TThis::LocationRefreshPeriod)
        .Default(TDuration::Seconds(2));

    registrar.Parameter("max_concurrent_locations_to_refresh", &TThis::MaxConcurrentLocationsToRefresh)
        .Default(10);

    registrar.Parameter("max_locations_awaiting_refresh", &TThis::MaxLocationsAwaitingRefresh)
        .Default(500);

    registrar.Parameter("max_unsuccessful_location_refresh_attempts", &TThis::MaxUnsuccessfulLocationRefreshAttempts)
        .Default(10);

    registrar.Parameter("schedule_chunk_seal_in_sequoia_refresh", &TThis::ScheduleChunkSealInSequoiaChunkRefresh)
        .Default(false);

    registrar.Parameter("enable_in_ghost_mode", &TThis::EnableInGhostMode)
        .Default(false);
    registrar.Parameter("ghost_full_heartbeats", &TThis::GhostFullHeartbeats)
        .Default(false);
    registrar.Parameter("ghost_incremental_heartbeats", &TThis::GhostIncrementalHeartbeats)
        .Default(false);
    registrar.Parameter("ghost_validation_heartbeats", &TThis::GhostValidationHeartbeats)
        .Default(false);
    registrar.Parameter("ghost_empty_validation_heartbeats", &TThis::GhostEmptyValidationHeartbeats)
        .Default(false);

    registrar.Parameter("throttle_sequoia_replica_modifications", &TThis::ThrottleSequoiaReplicaModifications)
        .Default(false);
    registrar.Parameter("enable_per_replica_sequoia_modifications_throttling", &TThis::EnablePerReplicaSequoiaModificationsThrottling)
        .Default(false);
    registrar.Parameter("throttle_incremental_heartbeat_sequoia_replica_modifications", &TThis::ThrottleIncrementalHeartbeatSequoiaReplicaModifications)
        .Default(true);
    registrar.Parameter("max_concurrent_sequoia_replica_modifications", &TThis::MaxConcurrentSequoiaReplicaModifications)
        .Default(100)
        .GreaterThanOrEqual(0);
    registrar.Parameter("max_concurrent_replicas_in_sequoia_replica_modifications", &TThis::MaxConcurrentReplicasInSequoiaReplicaModifications)
        .Default(5'000'000)
        .GreaterThanOrEqual(0);

    registrar.Parameter("always_show_master_last_seen_replicas", &TThis::AlwaysShowMasterLastSeenReplicas)
        .Default(false)
        .DontSerializeDefault();

    registrar.Postprocessor([] (TThis* config) {
        // COMPAT(grphil).
        if (!config->BlobReplicasStoreConfig) {
            auto regularStoreConfig = New<TDynamicSequoiaChunkReplicasStoreConfig>();
            regularStoreConfig->StoreInSequoia = config->Enable;
            regularStoreConfig->ReplicasPercentage = config->CompatReplicasPercentage;
            regularStoreConfig->FetchReplicasFromSequoia = config->CompatFetchReplicasFromSequoia;
            regularStoreConfig->StoreSequoiaReplicasOnMaster = config->CompatStoreSequoiaReplicasOnMaster;
            regularStoreConfig->ProcessRemovedSequoiaReplicasOnMaster = config->CompatProcessRemovedSequoiaReplicasOnMaster;
            regularStoreConfig->ValidateSequoiaReplicasFetch = config->CompatValidateSequoiaReplicasFetch;
            regularStoreConfig->AllowExtraMasterReplicasDuringValidation = config->CompatAllowExtraMasterReplicasDuringValidation;
            config->BlobReplicasStoreConfig = regularStoreConfig;
        }

        if (config->Enable && config->EnableInGhostMode) {
            THROW_ERROR_EXCEPTION("Can not have both enable and enable_in_ghost_mode for Sequoia chunk replicas");
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

TDynamicSequoiaChunkReplicasConfigPtr CopySequoiaChunkReplicasConfig(TDynamicSequoiaChunkReplicasConfigPtr config)
{
    return CloneYsonStruct(config);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicSequoiaChunkReplicasStoreConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("store_in_sequoia", &TThis::StoreInSequoia)
        .Default(false);

    registrar.Parameter("replicas_percentage", &TThis::ReplicasPercentage)
        .Default(0)
        .InRange(0, 100);

    registrar.Parameter("fetch_replicas_from_sequoia", &TThis::FetchReplicasFromSequoia)
        .Default(false);

    registrar.Parameter("store_sequoia_replicas_on_master", &TThis::StoreSequoiaReplicasOnMaster)
        .Default(true);

    registrar.Parameter("store_sequoia_replicas_on_master_percentage", &TThis::StoreSequoiaReplicasOnMasterPercentage)
        .Default(100)
        .InRange(0, 100);

    registrar.Parameter("process_removed_sequoia_replicas_on_master", &TThis::ProcessRemovedSequoiaReplicasOnMaster)
        .Default(true);

    registrar.Parameter("validate_sequoia_replicas_fetch", &TThis::ValidateSequoiaReplicasFetch)
        .Default(false);

    registrar.Parameter("allow_extra_master_replicas_during_validation", &TThis::AllowExtraMasterReplicasDuringValidation)
        .Default(true);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicChunkAutotomizerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("transaction_update_period", &TThis::TransactionUpdatePeriod)
        .Default(TDuration::Minutes(10));

    registrar.Parameter("refresh_period", &TThis::RefreshPeriod)
        .Default(TDuration::MilliSeconds(500));

    registrar.Parameter("chunk_unstage_period", &TThis::ChunkUnstagePeriod)
        .Default(TDuration::Seconds(5));

    registrar.Parameter("tail_chunks_per_allocation", &TThis::TailChunksPerAllocation)
        .Default(2);

    registrar.Parameter("max_chunks_per_unstage", &TThis::MaxChunksPerUnstage)
        .Default(1000);

    registrar.Parameter("max_chunks_per_refresh", &TThis::MaxChunksPerRefresh)
        .Default(5000);
    registrar.Parameter("max_changed_chunks_per_refresh", &TThis::MaxChangedChunksPerRefresh)
        .Default(1000);

    registrar.Parameter("max_concurrent_jobs_per_chunk", &TThis::MaxConcurrentJobsPerChunk)
        .Default(3);

    registrar.Parameter("job_speculaltion_timeout", &TThis::JobSpeculationTimeout)
        .Default(TDuration::Seconds(3));

    registrar.Parameter("job_timeout", &TThis::JobTimeout)
        .Default(TDuration::Seconds(30));

    registrar.Parameter("schedule_urgent_jobs", &TThis::ScheduleUrgentJobs)
        .Default(true);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicChunkManagerTestingConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("force_unreliable_seal", &TThis::ForceUnreliableSeal)
        .Default(false);

    registrar.Parameter("disable_removing_replicas_from_destroyed_queue", &TThis::DisableRemovingReplicasFromDestroyedQeueue)
        .Default(false);

    registrar.Parameter("disable_sequoia_chunk_refresh", &TThis::DisableSequoiaChunkRefresh)
        .Default(false);

    registrar.Parameter("sleep_duration_before_sequoia_replica_modifications", &TThis::SleepDurationBeforeSequoiaReplicaModifications)
        .Default(std::nullopt)
        .DontSerializeDefault();
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicConsistentReplicaPlacementConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(false);

    registrar.Parameter("enable_pull_replication", &TThis::EnablePullReplication)
        .Default(false);

    registrar.Parameter("token_distribution_bucket_count", &TThis::TokenDistributionBucketCount)
        .Default(5)
        .GreaterThanOrEqual(1);

    registrar.Parameter("token_redistribution_period", &TThis::TokenRedistributionPeriod)
        .Default(TDuration::Seconds(30));

    registrar.Parameter("tokens_per_node", &TThis::TokensPerNode)
        .Default(1)
        .GreaterThanOrEqual(1);

    registrar.Parameter("replicas_per_chunk", &TThis::ReplicasPerChunk)
        .Default(DefaultConsistentReplicaPlacementReplicasPerChunk)
        .GreaterThanOrEqual(std::max(
            ChunkReplicaIndexBound,
            NChunkClient::MaxReplicationFactor));
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicChunkProlongatorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(false);

    registrar.Parameter("max_queue_size", &TThis::MaxQueueSize)
        .Default(100'000)
        .GreaterThanOrEqual(0);

    registrar.Parameter("queue_ttl", &TThis::QueueTtl)
        .Default(TDuration::Minutes(30));

    registrar.Parameter("queue_trim_period", &TThis::QueueTrimPeriod)
        .Default(TDuration::Minutes(1));
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicChunkManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable_chunk_replicator", &TThis::EnableChunkReplicator)
        .Default(true);

    registrar.Parameter("enable_chunk_sealer", &TThis::EnableChunkSealer)
        .Default(true);

    registrar.Parameter("enable_chunk_autotomizer", &TThis::EnableChunkAutotomizer)
        .Default(false);

    registrar.Parameter("replica_approve_timeout", &TThis::ReplicaApproveTimeout)
        .Default(TDuration::Seconds(60));

    registrar.Parameter("max_misscheduled_replication_jobs_per_heartbeat", &TThis::MaxMisscheduledReplicationJobsPerHeartbeat)
        .Default(128);
    registrar.Parameter("max_misscheduled_repair_jobs_per_heartbeat", &TThis::MaxMisscheduledRepairJobsPerHeartbeat)
        .Default(128);
    registrar.Parameter("max_misscheduled_removal_jobs_per_heartbeat", &TThis::MaxMisscheduledRemovalJobsPerHeartbeat)
        .Default(128);
    registrar.Parameter("max_misscheduled_seal_jobs_per_heartbeat", &TThis::MaxMisscheduledSealJobsPerHeartbeat)
        .Default(128);
    registrar.Parameter("max_misscheduled_merge_jobs_per_heartbeat", &TThis::MaxMisscheduledMergeJobsPerHeartbeat)
        .Default(128);

    registrar.Parameter("max_running_replication_jobs_per_target_node", &TThis::MaxRunningReplicationJobsPerTargetNode)
        .Default(128);

    registrar.Parameter("max_unsuccessful_schedule_seal_job_attempts_per_chunk_replica", &TThis::MaxUnsuccessfulScheduleSealJobAttemptsPerChunkReplica)
        .Default(10);

    registrar.Parameter("enable_chunk_refresh", &TThis::EnableChunkRefresh)
        .Default(true);
    registrar.Parameter("chunk_refresh_delay", &TThis::ChunkRefreshDelay)
        .Default(TDuration::Seconds(90));
    registrar.Parameter("chunk_refresh_period", &TThis::ChunkRefreshPeriod)
        .Default(TDuration::MilliSeconds(100));

    registrar.Parameter("delay_recently_confirmed_chunks_refresh", &TThis::DelayRecentlyConfirmedChunksRefresh)
        .Default(true)
        .DontSerializeDefault();

    registrar.Parameter("max_blob_chunks_per_refresh", &TThis::MaxBlobChunksPerRefresh)
        .Default(8000)
        .Alias("max_chunks_per_refresh");
    registrar.Parameter("max_journal_chunks_per_refresh", &TThis::MaxJournalChunksPerRefresh)
        .Default(6000);

    registrar.Parameter("max_unsuccessfull_refresh_attempts", &TThis::MaxUnsuccessfullRefreshAttempts)
        .Default(10);

    registrar.Parameter("max_chunk_refresh_queue_wait_time", &TThis::MaxChunkRefreshQueueWaitTime)
        .Default(TDuration::Minutes(10))
        .DontSerializeDefault();

    registrar.Parameter("max_global_chunk_refresh_queue_wait_time", &TThis::MaxGlobalChunkRefreshQueueWaitTime)
        .Default(TDuration::Minutes(40))
        .DontSerializeDefault();

    registrar.Parameter("replicator_enabled_check_period", &TThis::ReplicatorEnabledCheckPeriod)
        .Default(TDuration::Seconds(30));

    registrar.Parameter("enable_chunk_requisition_update", &TThis::EnableChunkRequisitionUpdate)
        .Default(true);
    registrar.Parameter("scheduled_chunk_requisition_updates_flush_period", &TThis::ScheduledChunkRequisitionUpdatesFlushPeriod)
        .Default(TDuration::MilliSeconds(100));
    registrar.Parameter("chunk_requisition_update_period", &TThis::ChunkRequisitionUpdatePeriod)
        .Default(TDuration::MilliSeconds(100));

    registrar.Parameter("max_chunks_per_requisition_update_scheduling", &TThis::MaxChunksPerRequisitionUpdateScheduling)
        .GreaterThan(0)
        .Default(14000);
    registrar.Parameter("max_blob_chunks_per_requisition_update", &TThis::MaxBlobChunksPerRequisitionUpdate)
        .Default(8000)
        .Alias("max_chunks_per_requisition_update");
    registrar.Parameter("max_time_per_blob_chunk_requisition_update", &TThis::MaxTimePerBlobChunkRequisitionUpdate)
        .Default(TDuration::MilliSeconds(80))
        .Alias("max_time_per_requisition_update");
    registrar.Parameter("max_journal_chunks_per_requisition_update", &TThis::MaxJournalChunksPerRequisitionUpdate)
        .Default(6000);
    registrar.Parameter("max_time_per_journal_chunk_requisition_update", &TThis::MaxTimePerJournalChunkRequisitionUpdate)
        .Default(TDuration::MilliSeconds(60));

    registrar.Parameter("finished_chunk_lists_requisition_traverse_flush_period", &TThis::FinishedChunkListsRequisitionTraverseFlushPeriod)
        .Default(TDuration::Seconds(1));

    registrar.Parameter("chunk_samples_update_period", &TThis::ChunkSamplesUpdatePeriod)
        .Default(TDuration::Seconds(1));
    registrar.Parameter("max_chunks_sample_size_per_cell", &TThis::MaxChunksSampleSizePerCell)
        .Default(TThis::DefaultMaxChunksSampleSizePerCell);

    registrar.Parameter("chunk_seal_backoff_time", &TThis::ChunkSealBackoffTime)
        .Default(TDuration::Seconds(30));
    registrar.Parameter("journal_rpc_timeout", &TThis::JournalRpcTimeout)
        .Default(TDuration::Seconds(15));
    registrar.Parameter("quorum_session_delay", &TThis::QuorumSessionDelay)
        .Default(TDuration::Seconds(5));
    registrar.Parameter("max_chunks_per_seal_queue_scan", &TThis::MaxChunksPerSealQueueScan)
        .GreaterThan(0)
        .Default(10000);
    registrar.Parameter("max_chunks_per_seal", &TThis::MaxChunksPerSeal)
        .GreaterThan(0)
        .Default(10000);
    registrar.Parameter("max_chunks_per_global_seal_scan", &TThis::MaxChunksPerGlobalSealScan)
        .GreaterThan(0)
        .Default(100000);
    registrar.Parameter("max_concurrent_chunk_seals", &TThis::MaxConcurrentChunkSeals)
        .GreaterThan(0)
        .Default(10);
    registrar.Parameter("max_unsuccessful_seal_attempts", &TThis::MaxUnsuccessfulSealAttempts)
        .Default(10);

    registrar.Parameter("max_chunks_per_fetch", &TThis::MaxChunksPerFetch)
        .GreaterThan(0)
        .Default(1000000);

    registrar.Parameter("job_timeout", &TThis::JobTimeout)
        .Default(TDuration::Minutes(5));

    registrar.Parameter("safe_online_node_count", &TThis::SafeOnlineNodeCount)
        .GreaterThanOrEqual(0)
        .Default(0);
    registrar.Parameter("safe_lost_chunk_fraction", &TThis::SafeLostChunkFraction)
        .InRange(0.0, 1.0)
        .Default(0.5);
    registrar.Parameter("safe_lost_chunk_count", &TThis::SafeLostChunkCount)
        .GreaterThan(0)
        .Default(1000);

    registrar.Parameter("repair_job_memory_usage", &TThis::RepairJobMemoryUsage)
        .Default(256_MB)
        .GreaterThanOrEqual(0);

    registrar.Parameter("force_rack_awareness_for_erasure_parts", &TThis::ForceRackAwarenessForErasureParts)
        .Default(false);

    registrar.Parameter("force_host_awareness_for_erasure_parts", &TThis::ForceHostAwarenessForErasureParts)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("job_throttler", &TThis::JobThrottler)
        .DefaultCtor([] {
            auto jobThrottler = New<NConcurrency::TThroughputThrottlerConfig>();
            jobThrottler->Limit = 10'000;

            return jobThrottler;
        });

    registrar.Parameter("per_type_job_throttlers", &TThis::JobTypeToThrottler)
        .DefaultCtor([] {
            THashMap<EJobType, NConcurrency::TThroughputThrottlerConfigPtr> jobTypeToThrottler;

            for (auto jobType : TEnumTraits<EJobType>::GetDomainValues()) {
                if (IsMasterJobType(jobType)) {
                    auto jobThrottler = EmplaceOrCrash(jobTypeToThrottler, jobType, New<NConcurrency::TThroughputThrottlerConfig>());
                    jobThrottler->second->Limit = 10'000;
                }
            }

            return jobTypeToThrottler;
        })
        .ResetOnLoad();

    registrar.Parameter("max_heavy_columns", &TThis::MaxHeavyColumns)
        .Default(30)
        .GreaterThanOrEqual(0);

    // COMPAT(abogutskiy): alias should be removed after migration to forbidden_compression_codecs option
    registrar.Parameter("forbidden_compression_codecs", &TThis::ForbiddenCompressionCodecs)
        .Alias("deprecated_codec_ids")
        .Default();

    // COMPAT(abogutskiy): alias should be removed after migration to forbidden_compression_codec_name_to_alias option
    registrar.Parameter("forbidden_compression_codec_name_to_alias", &TThis::ForbiddenCompressionCodecNameToAlias)
        .Alias("deprecated_codec_name_to_alias")
        .Default();

    registrar.Parameter("forbidden_erasure_codecs", &TThis::ForbiddenErasureCodecs)
        .Default();

    registrar.Parameter("max_oldest_part_missing_chunks", &TThis::MaxOldestPartMissingChunks)
        .Default(100);

    registrar.Parameter("data_node_tracker", &TThis::DataNodeTracker)
        .DefaultNew();

    registrar.Parameter("chunk_tree_balancer", &TThis::ChunkTreeBalancer)
        .DefaultNew();

    registrar.Parameter("chunk_merger", &TThis::ChunkMerger)
        .DefaultNew();

    registrar.Parameter("master_cell_chunk_statistics_collector", &TThis::MasterCellChunkStatisticsCollector)
        .DefaultNew();

    registrar.Parameter("chunk_reincarnator", &TThis::ChunkReincarnator)
        .DefaultNew();

    registrar.Parameter("ally_replica_manager", &TThis::AllyReplicaManager)
        .DefaultNew();

    registrar.Parameter("consistent_replica_placement", &TThis::ConsistentReplicaPlacement)
        .DefaultNew();

    registrar.Parameter("destroyed_replicas_profiling_period", &TThis::DestroyedReplicasProfilingPeriod)
        .Default(TDuration::Minutes(5));

    registrar.Parameter("chunk_autotomizer", &TThis::ChunkAutotomizer)
        .DefaultNew();

    registrar.Parameter("sequoia_chunk_replicas", &TThis::SequoiaChunkReplicas)
        .DefaultNew();

    registrar.Parameter("finished_jobs_queue_size", &TThis::FinishedJobsQueueSize)
        .GreaterThanOrEqual(0)
        .Default(50'000);

    registrar.Parameter("abort_jobs_on_epoch_finish", &TThis::AbortJobsOnEpochFinish)
        .Default(true);

    registrar.Parameter("enable_per_node_incremental_heartbeat_profiling", &TThis::EnablePerNodeIncrementalHeartbeatProfiling)
        .Default(false);

    registrar.Parameter("testing", &TThis::Testing)
        .DefaultNew();

    registrar.Parameter("use_data_center_aware_replicator", &TThis::UseDataCenterAwareReplicator)
        .Default(false);

    registrar.Parameter("use_host_aware_replicator", &TThis::UseHostAwareReplicator)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("storage_data_centers", &TThis::StorageDataCenters)
        .Default();

    registrar.Parameter("banned_storage_data_centers", &TThis::BannedStorageDataCenters)
        .Default();

    registrar.Parameter("temporarily_unavailable_storage_data_centers", &TThis::TemporarilyUnavailableStorageDataCenters)
        .Default();

    registrar.Parameter("temporarily_unavailable_extra_failure_domain_tolerance", &TThis::TemporarilyUnavailableExtraFailureDomainTolerance)
        .GreaterThanOrEqual(0)
        .Default(1);

    registrar.Parameter("profiling_period", &TThis::ProfilingPeriod)
        .Default(DefaultProfilingPeriod);


    registrar.Parameter("removal_job_schedule_delay", &TThis::RemovalJobScheduleDelay)
        .Default(TDuration::Minutes(3));

    registrar.Parameter("disposed_pending_restart_node_chunk_refresh_delay", &TThis::DisposedPendingRestartNodeChunkRefreshDelay)
        .Default(TDuration::Minutes(1));

    registrar.Parameter("virtual_chunk_map_read_result_limit", &TThis::VirtualChunkMapReadResultLimit)
        .GreaterThanOrEqual(0)
        .Default(100);

    registrar.Parameter("enable_chunk_schemas", &TThis::EnableChunkSchemas)
        .Default(true);

    registrar.Parameter("enable_two_random_choices_write_target_allocation", &TThis::EnableTwoRandomChoicesWriteTargetAllocation)
        .Default(true);

    registrar.Parameter("nodes_to_check_before_giving_up_on_write_target_allocation", &TThis::NodesToCheckBeforeGivingUpOnWriteTargetAllocation)
        .Default(32);

    registrar.Parameter("enable_node_write_session_limit_on_write_target_allocation", &TThis::EnableNodeWriteSessionLimitOnWriteTargetAllocation)
        .Default(false);

    // NB: For testing purposes only.
    registrar.Parameter("enable_node_write_session_limit_for_user_on_write_target_allocation", &TThis::EnableNodeWriteSessionLimitForUserOnWriteTargetAllocation)
        .Default(false);

    registrar.Parameter("node_write_session_limit_fraction_on_write_target_allocation", &TThis::NodeWriteSessionLimitFractionOnWriteTargetAllocation)
        .InRange(0.0, 1.0)
        .Default(1.0);

    registrar.Parameter("data_center_failure_detector", &TThis::DataCenterFailureDetector)
        .DefaultNew();

    registrar.Parameter("use_hunk_specific_media_for_requisition_updates", &TThis::UseHunkSpecificMediaForRequisitionUpdates)
        .Default(true);

    registrar.Parameter("enable_repair_via_replication", &TThis::EnableRepairViaReplication)
        .Default(false);

    registrar.Parameter("enable_repair_via_replication_for_lost_chunks", &TThis::EnableRepairViaReplicationForLostChunks)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("max_lost_vital_chunks_to_log", &TThis::MaxLostVitalChunksToLog)
        .Default(100)
        .DontSerializeDefault();

    registrar.Parameter("max_lost_chunks_to_report_in_detailed_replication_statistics", &TThis::MaxLostChunksToReportInDetailedReplicationStatistics)
        .Default(500)
        .GreaterThan(0)
        .DontSerializeDefault();

    registrar.Parameter("always_fetch_non_online_replicas", &TThis::AlwaysFetchNonOnlineReplicas)
        .Default(true)
        .DontSerializeDefault();

    registrar.Parameter("refresh_node_on_registered", &TThis::RefreshNodeOnRegistered)
        .Default(true);

    registrar.Parameter("refresh_node_on_online", &TThis::RefreshNodeOnOnline)
        .Default(false);

    registrar.Parameter("update_historically_non_vital_in_unexport", &TThis::UpdateHistoricallyNonVitalInUnexport)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter(
        "update_historically_non_vital_on_chunk_creation_and_export",
        &TThis::UpdateHistoricallyNonVitalOnChunkCreationAndExport)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("allow_offshore_media", &TThis::AllowOffshoreMedia)
        .Default(false);

    registrar.Parameter("max_verbosely_logged_chunks", &TThis::MaxVerboselyLoggedChunks)
        .Default(50);

    registrar.Parameter("max_verbose_logging_enabled_duration", &TThis::MaxVerboseLoggingEnabledDuration)
        .Default(TDuration::Days(1));

    registrar.Parameter("recompute_historically_non_vital_on_requisition_update", &TThis::RecomputeHistoricallyNonVitalOnRequisitionUpdate)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("chunk_prolongator", &TThis::ChunkProlongator)
        .DefaultNew();

    registrar.Parameter("enable_permission_validation_during_upload", &TThis::EnablePermissionValidationDuringUpload)
        .Default(false)
        .DontSerializeDefault();

    registrar.Postprocessor([] (TThis* config) {
        for (const auto& dataCenter : config->BannedStorageDataCenters) {
            if (config->TemporarilyUnavailableStorageDataCenters.contains(dataCenter)) {
                THROW_ERROR_EXCEPTION(
                    "Storage data center %Qv cannot be both banned and temporarily unavailable",
                    dataCenter);
            }
        }

        auto& jobTypeToThrottler = config->JobTypeToThrottler;
        for (auto jobType : TEnumTraits<EJobType>::GetDomainValues()) {
            if (IsMasterJobType(jobType) && !jobTypeToThrottler.contains(jobType)) {
                auto jobThrottler = EmplaceOrCrash(jobTypeToThrottler, jobType, New<NConcurrency::TThroughputThrottlerConfig>());
                jobThrottler->second->Limit = 10'000;
            }
        }

        const auto& sequoiaReplicasConfig = config->SequoiaChunkReplicas;
        const auto& dataNodeTrackerConfig = config->DataNodeTracker;

        if (sequoiaReplicasConfig->Enable && config->AllowOffshoreMedia) {
            THROW_ERROR_EXCEPTION("Offshore media and Sequoia replicas cannot coexist (yet)");
        }

        if (sequoiaReplicasConfig->Enable && sequoiaReplicasConfig->BatchIncrementalHeartbeat) {
            if (dataNodeTrackerConfig->EnableChunkReplicasThrottlingInHeartbeats) {
                if (dataNodeTrackerConfig->MaxConcurrentChunkReplicasDuringIncrementalHeartbeat <
                    sequoiaReplicasConfig->MaxReplicasInIncrementalHeartbeatBatch * 2)
                {
                    // We should allow at least twice of MaxReplicasInIncrementalHeartbeatBatch so that batching does not get stuck.
                    THROW_ERROR_EXCEPTION("max_concurrent_chunk_replicas_during_incremental_heartbeat should be at least twice of Sequoia max_replicas_in_incremental_heartbeat_batch");
                }
            } else {
                if (dataNodeTrackerConfig->MaxConcurrentIncrementalHeartbeats <=
                    sequoiaReplicasConfig->MaxRequestsInIncrementalHeartbeatBatch)
                {
                    THROW_ERROR_EXCEPTION("max_concurrent_incremental_heartbeats should be greater than Sequoia max_requests_in_incremental_heartbeat_batch");
                }
            }
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicChunkServiceConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable_per_user_request_weight_throttling", &TThis::EnablePerUserRequestWeightThrottling)
        .Default(true);
    registrar.Parameter("enable_per_user_request_bytes_throttling", &TThis::EnablePerUserRequestBytesThrottling)
        .Default(false);

    registrar.Parameter("default_request_weight_throttler_config", &TThis::DefaultRequestWeightThrottler)
        .DefaultNew();

    registrar.Parameter("default_per_user_request_weight_throttler", &TThis::DefaultPerUserRequestWeightThrottler)
        .Alias("default_per_user_request_weight_throttler_config")
        .DefaultNew();
    registrar.Parameter("default_per_user_request_bytes_throttler", &TThis::DefaultPerUserRequestBytesThrottler)
        .Alias("default_per_user_request_bytes_throttler_config")
        .DefaultNew();

    registrar.Parameter("use_lazy_transaction_externalization", &TThis::UseLazyTransactionExternalization)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("alert_on_chunk_service_execute_batch", &TThis::AlertOnChunkServiceExecuteBatch)
        .Default(false);
}

////////////////////////////////////////////////////////////////////////////////

void TS3ConnectionConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("url", &TThis::Url)
        .Default();
    registrar.Parameter("region", &TThis::Region)
        .Default();
    registrar.Parameter("bucket", &TThis::Bucket)
        .Default();

    registrar.Parameter("access_key_id", &TThis::AccessKeyId)
        .Default();
    registrar.Parameter("secret_access_key", &TThis::SecretAccessKey)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TS3ClientConfig::Register(TRegistrar /*registrar*/)
{ }

////////////////////////////////////////////////////////////////////////////////

void TDynamicDataCenterFaultThresholdsConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("online_node_count_to_disable", &TThis::OnlineNodeCountToDisable)
        .GreaterThanOrEqual(0)
        .Default(0);
    registrar.Parameter("online_node_count_to_enable", &TThis::OnlineNodeCountToEnable)
        .GreaterThanOrEqual(0)
        .Default(0);
    registrar.Parameter("online_node_fraction_to_disable", &TThis::OnlineNodeFractionToDisable)
        .InRange(0.0, 1.0)
        .Default(0.0);
    registrar.Parameter("online_node_fraction_to_enable", &TThis::OnlineNodeFractionToEnable)
        .InRange(0.0, 1.0)
        .Default(0.0);

    registrar.Postprocessor([] (TThis* config) {
        auto throwIfEnableThresholdLessThanDisable = [] (std::string_view thresholdType) {
            THROW_ERROR_EXCEPTION(
                "\"online_node_%v_to_disable\" must be less or equal"
                "than \"online_node_%v_to_enable\"",
                thresholdType,
                thresholdType);
        };

        if (config->OnlineNodeCountToDisable > config->OnlineNodeCountToEnable) {
            throwIfEnableThresholdLessThanDisable("count");
        }
        if (config->OnlineNodeFractionToDisable > config->OnlineNodeFractionToEnable) {
            throwIfEnableThresholdLessThanDisable("fraction");
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicDataCenterFailureDetectorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(false);

    registrar.Parameter("default_thresholds", &TThis::DefaultThresholds)
        .DefaultNew();

    registrar.Parameter("data_center_thresholds", &TThis::DataCenterThresholds)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkServer
