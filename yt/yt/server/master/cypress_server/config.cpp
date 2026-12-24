#include "config.h"

#include "private.h"

#include <yt/yt/ytlib/journal_client/helpers.h>

namespace NYT::NCypressServer {

////////////////////////////////////////////////////////////////////////////////

void TDynamicCypressManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("default_file_replication_factor", &TThis::DefaultFileReplicationFactor)
        .Default(3)
        .InRange(NChunkClient::MinReplicationFactor, NChunkClient::MaxReplicationFactor);
    registrar.Parameter("default_table_replication_factor", &TThis::DefaultTableReplicationFactor)
        .Default(3)
        .InRange(NChunkClient::MinReplicationFactor, NChunkClient::MaxReplicationFactor);
    registrar.Parameter("default_journal_erasure_codec", &TThis::DefaultJournalErasureCodec)
        .Default(NErasure::ECodec::None);
    registrar.Parameter("default_journal_replication_factor", &TThis::DefaultJournalReplicationFactor)
        .Default(3)
        .InRange(NChunkClient::MinReplicationFactor, NChunkClient::MaxReplicationFactor);
    registrar.Parameter("default_journal_read_quorum", &TThis::DefaultJournalReadQuorum)
        .Default(2)
        .InRange(NChunkClient::MinReplicationFactor, NChunkClient::MaxReplicationFactor);
    registrar.Parameter("default_journal_write_quorum", &TThis::DefaultJournalWriteQuorum)
        .Default(2)
        .InRange(NChunkClient::MinReplicationFactor, NChunkClient::MaxReplicationFactor);

    registrar.Parameter("default_hunk_storage_erasure_codec", &TThis::DefaultHunkStorageErasureCodec)
        .Default(NErasure::ECodec::None);
    registrar.Parameter("default_hunk_storage_replication_factor", &TThis::DefaultHunkStorageReplicationFactor)
        .Default(3)
        .InRange(NChunkClient::MinReplicationFactor, NChunkClient::MaxReplicationFactor);
    registrar.Parameter("default_hunk_storage_read_quorum", &TThis::DefaultHunkStorageReadQuorum)
        .Default(2)
        .InRange(NChunkClient::MinReplicationFactor, NChunkClient::MaxReplicationFactor);
    registrar.Parameter("default_hunk_storage_write_quorum", &TThis::DefaultHunkStorageWriteQuorum)
        .Default(2)
        .InRange(NChunkClient::MinReplicationFactor, NChunkClient::MaxReplicationFactor);

    registrar.Parameter("statistics_flush_period", &TThis::StatisticsFlushPeriod)
        .GreaterThan(TDuration::Zero())
        .Default(TDuration::Seconds(1));
    registrar.Parameter("max_node_child_count", &TThis::MaxNodeChildCount)
        .GreaterThan(20)
        .Default(50000);
    registrar.Parameter("max_string_node_length", &TThis::MaxStringNodeLength)
        .GreaterThan(256)
        .Default(65536);
    registrar.Parameter("max_attribute_size", &TThis::MaxAttributeSize)
        .GreaterThan(256)
        .Default(16_MB);
    registrar.Parameter("max_document_fragment_size", &TThis::MaxDocumentFragmentSize)
        .Default()
        .GreaterThan(0);
    registrar.Parameter("max_map_node_key_length", &TThis::MaxMapNodeKeyLength)
        .GreaterThan(256)
        .Default(4096);

    registrar.Parameter("expiration_check_period", &TThis::ExpirationCheckPeriod)
        .Default(TDuration::Seconds(1));
    registrar.Parameter("max_expired_nodes_removals_per_commit", &TThis::MaxExpiredNodesRemovalsPerCommit)
        .Default(1000);
    registrar.Parameter("expiration_attempt_limit", &TThis::ExpirationAttemptLimit)
        .Default(3);
    registrar.Parameter("expiration_backoff_time", &TThis::ExpirationBackoffTime)
        .Default(TDuration::Seconds(10));
    registrar.Parameter("expiration_attempt_persist_period", &TThis::ExpirationAttemptPersistPeriod)
        .Default(TDuration::Seconds(10));
    registrar.Parameter("enable_authorized_expiration", &TThis::EnableAuthorizedExpiration)
        .Default(false);

    registrar.Parameter("recursive_resource_usage_cache_expiration_timeout", &TThis::RecursiveResourceUsageCacheExpirationTimeout)
        .Default(TDuration::Seconds(30));

    registrar.Parameter("default_external_cell_bias", &TThis::DefaultExternalCellBias)
        .Default(1.0)
        .InRange(0, MaxExternalCellBias);

    // COMPAT (h0pless)
    registrar.Parameter("enable_symlink_cyclicity_check", &TThis::EnableSymlinkCyclicityCheck)
        .Default(true);

    registrar.Parameter("enable_symlink_backfill", &TThis::EnableSymlinkBackfill)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("symlink_backfill_max_link_count", &TThis::SymlinkBackfillMaxLinkCount)
        .Default(10'000)
        .GreaterThan(0)
        .DontSerializeDefault();

    registrar.Parameter("use_better_check_when_rewriting_path", &TThis::UseBetterCheckWhenRewritingPath)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("graft_synchronization_period", &TThis::GraftSynchronizationPeriod)
        .Alias("portal_synchronization_period")
        .Default(TDuration::Minutes(1));

    registrar.Parameter("scion_removal_period", &TThis::ScionRemovalPeriod)
        .Default(TDuration::Seconds(30));

    registrar.Parameter("max_locks_per_transaction_subtree", &TThis::MaxLocksPerTransactionSubtree)
        .Default(100'000);

    registrar.Parameter("virtual_map_read_offload_batch_size", &TThis::VirtualMapReadOffloadBatchSize)
        .Default()
        .GreaterThanOrEqual(1);

    registrar.Parameter("enable_virtual_map_read_offload_authenticated_user_propagation", &TThis::EnableVirtualMapReadOffloadAuthenticatedUserPropagation)
        .Default(true);

    registrar.Parameter("cross_cell_copy_max_subtree_size", &TThis::CrossCellCopyMaxSubtreeSize)
        .Default(100'000)
        .GreaterThanOrEqual(0);

    registrar.Parameter("enable_intra_cell_cross_shard_links", &TThis::EnableIntraCellCrossShardLinks)
        .Default(true);

    // COMPAT(koloshmet)
    registrar.Parameter("enable_cross_cell_links", &TThis::EnableCrossCellLinks)
        .Default(false);

    // COMPAT(koloshmet)
    registrar.Parameter("enable_preserve_acl_during_move", &TThis::EnablePreserveAclDuringMove)
        .Default(true);

    registrar.Parameter("enable_acl_reset_on_copy_to_sequoia", &TThis::EnableAclResetOnCopyToSequoia)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("max_attribute_filter_size_to_log", &TThis::MaxAttributeFilterSizeToLog)
        .Default(20)
        .GreaterThan(0);

    registrar.Parameter("use_proper_branched_parent_in_lock_copy_destination", &TThis::UseProperBranchedParentInLockCopyDestination)
        .Default(true);

    registrar.Parameter("use_weaker_access_validation_check", &TThis::UseWeakerAccessValidationCheck)
        .Default(false);

    registrar.Parameter("enable_more_efficient_conflict_check", &TThis::EnableMoreEfficientConflictCheck)
        .Default(false)
        .DontSerializeDefault();
    registrar.Parameter("enable_even_more_efficient_conflict_check", &TThis::EnableEvenMoreEfficientConflictCheck)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("check_pending_locks_after_prelock_release", &TThis::CheckPendingLocksAfterPrelockRelease)
        .Default(true);

    registrar.Parameter("enable_recursive_node_removal_locking", &TThis::EnableRecursiveNodeRemovalLocking)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("default_optimize_for", &TThis::DefaultOptimizeFor)
        .Default(NTableClient::EOptimizeFor::Lookup);

    registrar.Parameter("default_dynamic_table_optimize_for", &TThis::DefaultDynamicTableOptimizeFor)
        .Default(NTableClient::EOptimizeFor::Scan);

    registrar.Parameter("ignore_rootstock_absence_on_scion_removal", &TThis::IgnoreRootstockAbsenceOnScionRemoval)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("enable_sequoia_node_state_validation_in_create_lock", &TThis::EnableSequoiaNodeStateValidationInCreateLock)
        .Default(false)
        .DontSerializeDefault();

    registrar.Postprocessor([] (TThis* config) {
        NJournalClient::ValidateJournalAttributes(
            config->DefaultJournalErasureCodec,
            config->DefaultJournalReplicationFactor,
            config->DefaultJournalReadQuorum,
            config->DefaultJournalWriteQuorum);
        NJournalClient::ValidateJournalAttributes(
            config->DefaultHunkStorageErasureCodec,
            config->DefaultHunkStorageReplicationFactor,
            config->DefaultHunkStorageReadQuorum,
            config->DefaultHunkStorageWriteQuorum);
    });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressServer
