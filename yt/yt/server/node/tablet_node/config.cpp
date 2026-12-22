#include "config.h"
#include "helpers.h"
#include "private.h"

#include <yt/yt/server/lib/tablet_node/config.h>

#include <yt/yt/server/lib/election/config.h>

#include <yt/yt/server/lib/hive/config.h>

#include <yt/yt/server/lib/transaction_supervisor/config.h>

#include <yt/yt/ytlib/chaos_client/config.h>

#include <yt/yt/library/dynamic_config/config.h>

#include <yt/yt/library/query/engine_api/config.h>

#include <yt/yt/library/re2/re2.h>

namespace NYT::NTabletNode {

using namespace NConcurrency;
using namespace NYTree;
using namespace NDistributedThrottler;
using namespace NTransactionSupervisor;

////////////////////////////////////////////////////////////////////////////////

void TTabletHydraManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("response_keeper", &TThis::ResponseKeeper)
        .DefaultNew();

    registrar.Preprocessor([] (auto* config) {
        config->EnableStateHashChecker = false;
        config->LeaderLeaseCheckPeriod = TDuration::Seconds(5);
        config->LeaderLeaseGraceDelay = TDuration::Seconds(31);
        config->LeaderLeaseTimeout = TDuration::Seconds(30);
        config->MaxChangelogRecordCount = 10'000'000;
        config->SnapshotBuildPeriod = TDuration::Minutes(20);
        config->AlertOnSnapshotFailure = false;
        config->MaxChangelogsForRecovery = 5;
    });
}

////////////////////////////////////////////////////////////////////////////////

void TTransactionManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("max_transaction_timeout", &TThis::MaxTransactionTimeout)
        .GreaterThan(TDuration())
        .Default(TDuration::Seconds(60));
    registrar.Parameter("barrier_check_period", &TThis::BarrierCheckPeriod)
        .Default(TDuration::MilliSeconds(100));
    registrar.Parameter("max_aborted_transaction_pool_size", &TThis::MaxAbortedTransactionPoolSize)
        .Default(1'000);
    registrar.Parameter("reject_incorrect_clock_cluster_tag", &TThis::RejectIncorrectClockClusterTag)
        .Default(false);
    registrar.Parameter("max_parallel_transaction_count", &TThis::MaxParallelTransactionCount)
        .Default(1'000'000)
        .GreaterThan(0);
}

////////////////////////////////////////////////////////////////////////////////

void TTransactionManagerDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("max_parallel_transaction_count", &TThis::MaxParallelTransactionCount)
        .GreaterThan(0)
        .Optional();
}

////////////////////////////////////////////////////////////////////////////////

void TTabletManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("pool_chunk_size", &TThis::PoolChunkSize)
        .GreaterThan(64_KB)
        .Default(1_MB);

    registrar.Parameter("max_blocked_row_wait_time", &TThis::MaxBlockedRowWaitTime)
        .Default(TDuration::Seconds(5));

    registrar.Parameter("preload_backoff_time", &TThis::PreloadBackoffTime)
        .Default(TDuration::Minutes(1));
    registrar.Parameter("compaction_backoff_time", &TThis::CompactionBackoffTime)
        .Default(TDuration::Minutes(1));
    registrar.Parameter("partition_split_merge_backoff_time", &TThis::PartitionSplitMergeBackoffTime)
        .Default(TDuration::Minutes(1));
    registrar.Parameter("flush_backoff_time", &TThis::FlushBackoffTime)
        .Default(TDuration::Minutes(1));

    registrar.Parameter("changelog_codec", &TThis::ChangelogCodec)
        .Default(NCompression::ECodec::Lz4);

    registrar.Parameter("client_timestamp_threshold", &TThis::ClientTimestampThreshold)
        .Default(TDuration::Minutes(1));

    registrar.Parameter("replicator_thread_pool_size", &TThis::ReplicatorThreadPoolSize)
        .GreaterThan(0)
        .Default(1);
    registrar.Parameter("replicator_soft_backoff_time", &TThis::ReplicatorSoftBackoffTime)
        .Default(TDuration::Seconds(3));
    registrar.Parameter("replicator_hard_backoff_time", &TThis::ReplicatorHardBackoffTime)
        .Default(TDuration::Seconds(60));

    registrar.Parameter("tablet_cell_decommission_check_period", &TThis::TabletCellDecommissionCheckPeriod)
        .Default(TDuration::Seconds(10));
    registrar.Parameter("tablet_cell_suspension_check_period", &TThis::TabletCellSuspensionCheckPeriod)
        .Default(TDuration::Seconds(10));

    registrar.Parameter("sleep_before_post_to_master", &TThis::SleepBeforePostToMaster)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TTabletManagerDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("replicator_thread_pool_size", &TThis::ReplicatorThreadPoolSize)
        .GreaterThan(0)
        .Optional();

    registrar.Parameter("extended_snapshot_eviction_timeout", &TThis::ExtendedSnapshotEvictionTimeout)
        .Default(TDuration::Minutes(3));

    registrar.Parameter("wait_on_read_only_smooth_movement_stage_timeout", &TThis::WaitOnReadOnlySmoothMovementStageTimeout)
        .Default(TDuration::MilliSeconds(500));

    registrar.Parameter("yield_before_building_lsm_actions", &TThis::YieldBeforeBuildingLsmActions)
        .Default(false);

    registrar.Parameter("account_active_store_lookup_hash_table_to_tablet_static", &TThis::AccountActiveStoreLookupHashTableToTabletStatic)
        .Default(true);
}

////////////////////////////////////////////////////////////////////////////////

void TTabletCellWriteManagerDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("failure_probability_before_write", &TThis::FailureProbabilityBeforeWrite)
        .InRange(0.0, 1.0)
        .Default();
    registrar.Parameter("failure_probability_after_write", &TThis::FailureProbabilityAfterWrite)
        .InRange(0.0, 1.0)
        .Default();

    registrar.Parameter("detect_transient_transactions_per_tablet", &TThis::DetectTransientTransactionsPerTablet)
        .Default(false);
}

////////////////////////////////////////////////////////////////////////////////

void TTabletHunkLockManagerDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("hunk_store_extra_lifetime", &TThis::HunkStoreExtraLifeTime)
        .Default(TDuration::Minutes(5));

    registrar.Parameter("unlock_check_period", &TThis::UnlockCheckPeriod)
        .Default(TDuration::Seconds(30));
}

////////////////////////////////////////////////////////////////////////////////

void TStoreBackgroundActivityOrchidConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("max_failed_task_count", &TThis::MaxFailedTaskCount)
        .GreaterThanOrEqual(0)
        .Default(100);
    registrar.Parameter("max_completed_task_count", &TThis::MaxCompletedTaskCount)
        .GreaterThanOrEqual(0)
        .Default(100);
}

////////////////////////////////////////////////////////////////////////////////

const TExponentialBackoffOptions TCompactionHintFetcherConfig::DefaultRetryBackoff{
    .InvocationCount = std::numeric_limits<int>::max(),
    .MinBackoff = TDuration::Seconds(5),
    .MaxBackoff = TDuration::Minutes(5),
    .BackoffMultiplier = 2.0,
};

void TCompactionHintFetcherConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("periodic_executor", &TThis::PeriodicExecutor)
        .Default({.Period = TDuration::Seconds(1)});
    registrar.Parameter("request_throttler", &TThis::RequestThrottler)
        .DefaultCtor([] { return TThroughputThrottlerConfig::Create(/*limit*/ 300); });
    registrar.Parameter("retry_backoff", &TThis::RetryBackoff)
        .Default(DefaultRetryBackoff);

    registrar.Postprocessor([] (TThis* config) {
        THROW_ERROR_EXCEPTION_UNLESS(
            config->RetryBackoff.InvocationCount == std::numeric_limits<int>::max(),
            "\"invocation_count\" must be equal to %v",
            std::numeric_limits<int>::max());
    });
}

////////////////////////////////////////////////////////////////////////////////

void TStoreFlusherConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("thread_pool_size", &TThis::ThreadPoolSize)
        .GreaterThan(0)
        .Default(2);
    registrar.Parameter("max_concurrent_flushes", &TThis::MaxConcurrentFlushes)
        .GreaterThanOrEqual(0)
        .Default(128);
    registrar.Parameter("min_forced_flush_data_size", &TThis::MinForcedFlushDataSize)
        .GreaterThan(0)
        .Default(1_MB);
}

////////////////////////////////////////////////////////////////////////////////

void TStoreFlusherDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(true);
    registrar.Parameter("forced_rotation_memory_ratio", &TThis::ForcedRotationMemoryRatio)
        .InRange(0.0, 1.0)
        .Optional();
    registrar.Parameter("thread_pool_size", &TThis::ThreadPoolSize)
        .GreaterThan(0)
        .Optional();
    registrar.Parameter("max_concurrent_flushes", &TThis::MaxConcurrentFlushes)
        .GreaterThanOrEqual(0)
        .Optional();
    registrar.Parameter("min_forced_flush_data_size", &TThis::MinForcedFlushDataSize)
        .GreaterThan(0)
        .Optional();
    registrar.Parameter("use_query_pool", &TThis::UseQueryPool)
        .Default(false);
    registrar.Parameter("orchid", &TThis::Orchid)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

void TStoreCompactorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("thread_pool_size", &TThis::ThreadPoolSize)
        .GreaterThan(0)
        .Default(4);
    registrar.Parameter("max_concurrent_compactions", &TThis::MaxConcurrentCompactions)
        .GreaterThanOrEqual(0)
        .Default(64);
    registrar.Parameter("max_concurrent_partitionings", &TThis::MaxConcurrentPartitionings)
        .GreaterThanOrEqual(0)
        .Default(16);
}

////////////////////////////////////////////////////////////////////////////////

void TStoreCompactorDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(true);
    registrar.Parameter("thread_pool_size", &TThis::ThreadPoolSize)
        .GreaterThan(0)
        .Optional();
    registrar.Parameter("max_concurrent_compactions", &TThis::MaxConcurrentCompactions)
        .GreaterThanOrEqual(0)
        .Optional();
    registrar.Parameter("max_concurrent_partitionings", &TThis::MaxConcurrentPartitionings)
        .GreaterThanOrEqual(0)
        .Optional();

    registrar.Parameter("compaction_hint_fetchers", &TThis::CompactionHintFetchers)
        .Default();

    registrar.Parameter("min_hash_digest_cache_capacity", &TThis::MinHashDigestCacheCapacity)
        .Default(100_MB);

    registrar.Parameter("max_compaction_structured_log_events", &TThis::MaxCompactionStructuredLogEvents)
        .GreaterThanOrEqual(0)
        .Default(500);
    registrar.Parameter("max_partitioning_structured_log_events", &TThis::MaxPartitioningStructuredLogEvents)
        .GreaterThanOrEqual(0)
        .Default(500);

    registrar.Parameter("orchid", &TThis::Orchid)
        .DefaultNew();

    registrar.Parameter("compaction_query_pool", &TThis::CompactionFairSharePool)
        .Optional();
    registrar.Parameter("partitioning_query_pool", &TThis::PartitioningFairSharePool)
        .Optional();
    registrar.Parameter("use_query_pool", &TThis::UseQueryPool)
        .Default(false);

    registrar.Parameter("reuse_compaction_invoker_for_writer_compression", &TThis::ReuseCompactionInvokerForWriterCompression)
        .Default(false);
    registrar.Parameter("reuse_compaction_invoker_for_reader_decompression", &TThis::ReuseCompactionInvokerForReaderDecompression)
        .Default(false);

    registrar.Parameter("starving_tables_tasks_ratio", &TThis::StarvingTablesTasksRatio)
        .InRange(0.0, 1.0)
        .Default(0.0);
    registrar.Parameter("background_task_history_window", &TThis::BackgroundTaskHistoryWindow)
        .GreaterThan(TDuration::Zero())
        .Default(TDuration::Minutes(10));

    registrar.Postprocessor([] (TThis* config) {
        for (auto& fetcher : config->CompactionHintFetchers) {
            if (!fetcher) {
                fetcher = New<TCompactionHintFetcherConfig>();
            }
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TGlobalStoresUpdateThrottlerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(false);
    registrar.Parameter("enable_flush", &TThis::EnableFlush)
        .Default(false);
    registrar.Parameter("enable_sweep", &TThis::EnableSweep)
        .Default(false);
    registrar.Parameter("rpc_timeout", &TThis::RpcTimeout)
        .Default(TDuration::Minutes(1));
    registrar.Parameter("no_such_method_backoff_time", &TThis::NoSuchMethodBackoffTime)
        .Default(TDuration::Hours(6));
}

////////////////////////////////////////////////////////////////////////////////

void TStoreTrimmerDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(true);
}

////////////////////////////////////////////////////////////////////////////////

void THunkChunkSweeperDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(true);
}

////////////////////////////////////////////////////////////////////////////////

TInMemoryManagerConfigPtr TInMemoryManagerConfig::ApplyDynamic(
    const TInMemoryManagerDynamicConfigPtr& dynamicConfig) const
{
    auto config = CloneYsonStruct(MakeStrong(this));
    UpdateYsonStructField(config->MaxConcurrentPreloads, dynamicConfig->MaxConcurrentPreloads);
    UpdateYsonStructField(config->InterceptedDataRetentionTime, dynamicConfig->InterceptedDataRetentionTime);
    UpdateYsonStructField(config->PingPeriod, dynamicConfig->PingPeriod);
    UpdateYsonStructField(config->ControlRpcTimeout, dynamicConfig->ControlRpcTimeout);
    UpdateYsonStructField(config->HeavyRpcTimeout, dynamicConfig->HeavyRpcTimeout);
    UpdateYsonStructField(config->RemoteSendBatchSize, dynamicConfig->RemoteSendBatchSize);
    UpdateYsonStructField(
        config->EnablePreliminaryNetworkThrottling,
        dynamicConfig->EnablePreliminaryNetworkThrottling);
    config->Postprocess();
    return config;
}

void TInMemoryManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("max_concurrent_preloads", &TThis::MaxConcurrentPreloads)
        .GreaterThanOrEqual(0)
        .Default(8);
    registrar.Parameter("intercepted_data_retention_time", &TThis::InterceptedDataRetentionTime)
        .Default(TDuration::Seconds(30));
    registrar.Parameter("ping_period", &TThis::PingPeriod)
        .Default(TDuration::Seconds(10));
    registrar.Parameter("control_rpc_timeout", &TThis::ControlRpcTimeout)
        .Default(TDuration::Seconds(10));
    registrar.Parameter("heavy_rpc_timeout", &TThis::HeavyRpcTimeout)
        .Default(TDuration::Seconds(20));
    registrar.Parameter("remote_send_batch_size", &TThis::RemoteSendBatchSize)
        .Default(16_MB);
    registrar.Parameter("workload_descriptor", &TThis::WorkloadDescriptor)
        .Default(TWorkloadDescriptor(EWorkloadCategory::UserBatch));
    registrar.Parameter("preload_throttler", &TThis::PreloadThrottler)
        .Optional();
    registrar.Parameter("enable_preliminary_network_throttling", &TThis::EnablePreliminaryNetworkThrottling)
        .Default(false);
}

////////////////////////////////////////////////////////////////////////////////

void TInMemoryManagerDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("max_concurrent_preloads", &TThis::MaxConcurrentPreloads)
        .GreaterThanOrEqual(0)
        .Optional();
    registrar.Parameter("intercepted_data_retention_time", &TThis::InterceptedDataRetentionTime)
        .Optional();
    registrar.Parameter("ping_period", &TThis::PingPeriod)
        .Optional();
    registrar.Parameter("control_rpc_timeout", &TThis::ControlRpcTimeout)
        .Optional();
    registrar.Parameter("heavy_rpc_timeout", &TThis::HeavyRpcTimeout)
        .Optional();
    registrar.Parameter("remote_send_batch_size", &TThis::RemoteSendBatchSize)
        .Optional();
    registrar.Parameter("enable_preliminary_network_throttling", &TThis::EnablePreliminaryNetworkThrottling)
        .Optional();
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionBalancerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("chunk_location_throttler", &TThis::ChunkLocationThrottler)
        .DefaultNew();
    registrar.Parameter("chunk_scraper", &TThis::ChunkScraper)
        .DefaultNew();
    registrar.Parameter("samples_fetcher", &TThis::SamplesFetcher)
        .DefaultNew();
    registrar.Parameter("min_partitioning_sample_count", &TThis::MinPartitioningSampleCount)
        .Default(10)
        .GreaterThanOrEqual(3);
    registrar.Parameter("max_partitioning_sample_count", &TThis::MaxPartitioningSampleCount)
        .Default(1'000)
        .GreaterThanOrEqual(10);
    registrar.Parameter("max_concurrent_samplings", &TThis::MaxConcurrentSamplings)
        .GreaterThanOrEqual(0)
        .Default(8);
    registrar.Parameter("resampling_period", &TThis::ResamplingPeriod)
        .Default(TDuration::Minutes(1));
    registrar.Parameter("split_retry_delay", &TThis::SplitRetryDelay)
        .Default(TDuration::Seconds(30));
}

TPartitionBalancerConfigPtr TPartitionBalancerConfig::ApplyDynamic(
    const TPartitionBalancerDynamicConfigPtr& dynamicConfig) const
{
    auto config = CloneYsonStruct(MakeStrong(this));
    UpdateYsonStructField(config->MinPartitioningSampleCount, dynamicConfig->MinPartitioningSampleCount);
    UpdateYsonStructField(config->MaxPartitioningSampleCount, dynamicConfig->MaxPartitioningSampleCount);
    UpdateYsonStructField(config->MaxConcurrentSamplings, dynamicConfig->MaxConcurrentSamplings);
    UpdateYsonStructField(config->SplitRetryDelay, dynamicConfig->SplitRetryDelay);
    config->Postprocess();
    return config;
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionBalancerDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(true);
    registrar.Parameter("min_partitioning_sample_count", &TThis::MinPartitioningSampleCount)
        .GreaterThanOrEqual(3)
        .Optional();
    registrar.Parameter("max_partitioning_sample_count", &TThis::MaxPartitioningSampleCount)
        .GreaterThanOrEqual(10)
        .Optional();
    registrar.Parameter("max_concurrent_samplings", &TThis::MaxConcurrentSamplings)
        .GreaterThanOrEqual(0)
        .Optional();
    registrar.Parameter("split_retry_delay", &TThis::SplitRetryDelay)
        .Optional();
}

////////////////////////////////////////////////////////////////////////////////

void TMasterConnectorConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("heartbeat_period", &TThis::HeartbeatPeriod)
        .Default(TDuration::Seconds(30));
    registrar.Parameter("heartbeat_period_splay", &TThis::HeartbeatPeriodSplay)
        .Default(TDuration::Seconds(1));
    registrar.Parameter("heartbeat_timeout", &TThis::HeartbeatTimeout)
        .Default(TDuration::Seconds(60));

    registrar.Parameter("heartbeat_executor", &TThis::HeartbeatExecutor)
        .Default({
            {
                .Period = TDuration::Seconds(30),
                .Splay = TDuration::Seconds(1),
                .Jitter = 0.0,
            },
            {
                .MinBackoff = TDuration::Seconds(5),
                .MaxBackoff = TDuration::Seconds(60),
                .BackoffMultiplier = 2.0,
            },
        });
    // COMPAT(cherepashka)
    registrar.Postprocessor([] (TThis* config) {
        config->HeartbeatExecutor.Period = config->HeartbeatPeriod;
        config->HeartbeatExecutor.Splay = config->HeartbeatPeriodSplay;
    });
}

////////////////////////////////////////////////////////////////////////////////

void TMasterConnectorDynamicConfig::Register(TRegistrar registrar)
{
    // TODO(cherepashka): make this yson struct.
    registrar.Parameter("heartbeat_executor", &TThis::HeartbeatExecutor)
        .Default();
    registrar.Parameter("heartbeat_timeout", &TThis::HeartbeatTimeout)
        .Default(TDuration::Seconds(60));
}

////////////////////////////////////////////////////////////////////////////////

void TResourceLimitsConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("slots", &TThis::Slots)
        .GreaterThanOrEqual(0)
        .Default(4);
    registrar.Parameter("tablet_static_memory", &TThis::TabletStaticMemory)
        .GreaterThanOrEqual(0)
        .Default(std::numeric_limits<i64>::max());
    registrar.Parameter("tablet_dynamic_memory", &TThis::TabletDynamicMemory)
        .GreaterThanOrEqual(0)
        .Default(std::numeric_limits<i64>::max());
}

////////////////////////////////////////////////////////////////////////////////

void TBackupManagerDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("checkpoint_feasibility_check_batch_period", &TThis::CheckpointFeasibilityCheckBatchPeriod)
        .Default(TDuration::MilliSeconds(100));
    registrar.Parameter("checkpoint_feasibility_check_backoff", &TThis::CheckpointFeasibilityCheckBackoff)
        .Default(TDuration::Seconds(1));
}

////////////////////////////////////////////////////////////////////////////////

void TStatisticsReporterConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(false);
    registrar.Parameter("max_tablets_per_transaction", &TThis::MaxTabletsPerTransaction)
        .Default(10'000)
        .GreaterThan(0);
    registrar.Parameter("report_backoff_time", &TThis::ReportBackoffTime)
        .Default(TDuration::Seconds(30));
    registrar.Parameter("write_timeout", &TThis::WriteTimeout)
        .Default(TDuration::Seconds(30));
    registrar.Parameter("table_path", &TThis::TablePath)
        .Default("//sys/tablet_balancer/performance_counters");

    registrar.Parameter("periodic_options",&TThis::PeriodicOptions)
        .Default({
            .Period = TDuration::Seconds(10),
            .Splay = TDuration::Seconds(5),
            .Jitter = 0.2,
        });
}

////////////////////////////////////////////////////////////////////////////////

void TOverloadReporterConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(false);

    registrar.Parameter("max_evaluator_cache_size", &TThis::MaxEvaluatorCacheSize)
        .Default(100);

    registrar.Parameter("periodic_executor", &TThis::PeriodicExecutor)
        .Default({
            .Period = TDuration::Seconds(10),
            .Splay = TDuration::Seconds(5),
            .Jitter = 0.2,
        });
}

////////////////////////////////////////////////////////////////////////////////

void TMediumThrottlersConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable_changelog_throttling", &TThis::EnableChangelogThrottling)
        .Default(false);
    registrar.Parameter("enable_blob_throttling", &TThis::EnableBlobThrottling)
        .Default(false);
    registrar.Parameter("throttle_timeout_fraction", &TThis::ThrottleTimeoutFraction)
        .Default(0.5);
    registrar.Parameter("max_throttling_time", &TThis::MaxThrottlingTime)
        .Default(TDuration::Minutes(5));
}

////////////////////////////////////////////////////////////////////////////////

void TCompressionDictionaryBuilderConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("thread_pool_size", &TThis::ThreadPoolSize)
        .GreaterThan(0)
        .Default(1);
    registrar.Parameter("max_concurrent_build_tasks", &TThis::MaxConcurrentBuildTasks)
        .GreaterThanOrEqual(0)
        .Default(2);
}

////////////////////////////////////////////////////////////////////////////////

void TCompressionDictionaryBuilderDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(true);
    registrar.Parameter("thread_pool_size", &TThis::ThreadPoolSize)
        .GreaterThan(0)
        .Optional();
    registrar.Parameter("max_concurrent_build_tasks", &TThis::MaxConcurrentBuildTasks)
        .GreaterThanOrEqual(0)
        .Optional();
}

////////////////////////////////////////////////////////////////////////////////

void TSmoothMovementTrackerTestingConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("delay_after_stage_at_source", &TThis::DelayAfterStageAtSource)
        .Default();
    registrar.Parameter("delay_after_stage_at_target", &TThis::DelayAfterStageAtTarget)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TSmoothMovementTrackerDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("testing", &TThis::Testing)
        .DefaultNew();

    registrar.Parameter("preload_wait_timeout", &TThis::PreloadWaitTimeout)
        .Default(TDuration::Minutes(1));

    registrar.Parameter("source_tablet_snapshot_eviction_timeout", &TThis::SourceTabletSnapshotEvictionTimeout)
        .Default(TDuration::Minutes(1));

    registrar.Parameter("barrier_transaction_abort_delay", &TThis::BarrierTransactionAbortDelay)
        .Default(TDuration::Zero());
}

////////////////////////////////////////////////////////////////////////////////

void TRowCacheControllerDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enabled", &TThis::Enabled)
        .Default(true);
    registrar.Parameter("period", &TThis::Period)
        .Default(TDuration::Minutes(2));
    registrar.Parameter("memory_limit_gap_in_bytes", &TThis::MemoryLimitGapInBytes)
        .Default(0)
        .GreaterThanOrEqual(0);
    registrar.Parameter("memory_limit_gap_fraction", &TThis::MemoryLimitGapFraction)
        .Default(0)
        .GreaterThanOrEqual(0)
        .LessThanOrEqual(1);
    registrar.Parameter("rotation_memory_threshold", &TThis::RotationMemoryThreshold)
        .Default(0.95)
        .GreaterThanOrEqual(0)
        .LessThanOrEqual(1);
    registrar.Parameter("allow_filling_available_memory", &TThis::AllowFillingAvailableMemory)
        .Default(false);
}

////////////////////////////////////////////////////////////////////////////////

void TErrorManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("deduplication_cache_timeout", &TThis::DeduplicationCacheTimeout)
        .Default(TDuration::Minutes(1));
    registrar.Parameter("error_expiration_timeout", &TThis::ErrorExpirationTimeout)
        .Default(TDuration::Minutes(30));
    registrar.Parameter("log_no_context_interval", &TThis::LogNoContextInterval)
        .Default(TDuration::Seconds(5));
}

////////////////////////////////////////////////////////////////////////////////

void TUserBanDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("ban_message", &TThis::BanMessage)
        .Default();
    registrar.Parameter("banned_user_regex", &TThis::BannedUserRegex)
        .Default();
    registrar.Parameter("failure_probability", &TThis::FailureProbability)
        .Default();
    registrar.Parameter("allowed_users", &TThis::AllowedUsers)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TTestingTabletNodeDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("reign_override", &TThis::ReignOverride)
        .Default(NHydra::InvalidReign);
}

////////////////////////////////////////////////////////////////////////////////

void TTabletNodeDynamicConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("slots", &TThis::Slots)
        .Optional();

    registrar.Parameter("tablet_manager", &TThis::TabletManager)
        .DefaultNew();

    registrar.Parameter("transaction_manager", &TThis::TransactionManager)
        .DefaultNew();

    registrar.Parameter("tablet_cell_write_manager", &TThis::TabletCellWriteManager)
        .DefaultNew();

    registrar.Parameter("hunk_lock_manager", &TThis::HunkLockManager)
        .DefaultNew();

    registrar.Parameter("throttlers", &TThis::Throttlers)
        .Optional();

    registrar.Parameter("distributed_throttlers", &TThis::DistributedThrottlers)
        .Optional();

    registrar.Parameter("store_compactor", &TThis::StoreCompactor)
        .DefaultNew();
    registrar.Parameter("store_flusher", &TThis::StoreFlusher)
        .DefaultNew();
    registrar.Parameter("store_trimmer", &TThis::StoreTrimmer)
        .DefaultNew();
    registrar.Parameter("hunk_chunk_sweeper", &TThis::HunkChunkSweeper)
        .DefaultNew();
    registrar.Parameter("partition_balancer", &TThis::PartitionBalancer)
        .DefaultNew();
    registrar.Parameter("in_memory_manager", &TThis::InMemoryManager)
        .DefaultNew();
    registrar.Parameter("compression_dictionary_builder", &TThis::CompressionDictionaryBuilder)
        .DefaultNew();
    registrar.Parameter("global_stores_update_throttler", &TThis::GlobalStoresUpdateThrottler)
        .DefaultNew();

    registrar.Parameter("versioned_chunk_meta_cache", &TThis::VersionedChunkMetaCache)
        .DefaultNew();

    registrar.Parameter("column_evaluator_cache", &TThis::ColumnEvaluatorCache)
        .DefaultNew();

    registrar.Parameter("enable_structured_logger", &TThis::EnableStructuredLogger)
        .Default(true);
    registrar.Parameter("full_structured_tablet_heartbeat_period", &TThis::FullStructuredTabletHeartbeatPeriod)
        .Default(TDuration::Minutes(5));
    registrar.Parameter("incremental_structured_tablet_heartbeat_period", &TThis::IncrementalStructuredTabletHeartbeatPeriod)
        .Default(TDuration::Seconds(5));

    registrar.Parameter("profiling_tag_export_mode", &TThis::ProfilingTagExportMode)
        .Default(EProfilingTagExportMode::TableTag);

    registrar.Parameter("master_connector", &TThis::MasterConnector)
        .DefaultNew();

    registrar.Parameter("security_manager", &TThis::SecurityManager)
        .DefaultNew();

    registrar.Parameter("backup_manager", &TThis::BackupManager)
        .DefaultNew();

    registrar.Parameter("smooth_movement_tracker", &TThis::SmoothMovementTracker)
        .DefaultNew();

    registrar.Parameter("user_ban", &TThis::UserBan)
        .DefaultNew();

    registrar.Parameter("overload_controller", &TThis::OverloadController)
        .DefaultNew();

    registrar.Parameter("statistics_reporter", &TThis::StatisticsReporter)
        .DefaultNew();

    registrar.Parameter("overload_reporter", &TThis::OverloadReporter)
        .DefaultNew();

    registrar.Parameter("error_manager", &TThis::ErrorManager)
        .DefaultNew();

    registrar.Parameter("row_cache_controller", &TThis::RowCacheController)
        .DefaultNew();

    registrar.Parameter("enable_chunk_fragment_reader_throttling", &TThis::EnableChunkFragmentReaderThrottling)
        .Default(false);

    registrar.Parameter("medium_throttlers", &TThis::MediumThrottlers)
        .DefaultNew();

    registrar.Parameter("compression_dictionary_cache", &TThis::CompressionDictionaryCache)
        .DefaultNew();

    registrar.Parameter("enable_changelog_network_usage_accounting", &TThis::EnableChangelogNetworkUsageAccounting)
        .Default(false);

    registrar.Parameter("enable_collocated_dat_node_throttling", &TThis::EnableCollocatedDatNodeThrottling)
        .Default(false);

    registrar.Parameter("enable_snapshot_network_throttling", &TThis::EnableSnapshotNetworkThrottling)
        .Default(false);

    registrar.Parameter("replication_card_updates_batcher", &TThis::ChaosReplicationCardUpdatesBatcher)
        .DefaultNew();

    registrar.Parameter("testing", &TThis::Testing)
        .Default();

    registrar.Parameter("client_cache", &TThis::ClientCache)
        .DefaultNew();

    registrar.Parameter("use_query_pool_for_bus_xfer", &TThis::UseQueryPoolForBusXfer)
        .Default(false);
    registrar.Parameter("use_query_pool_for_rpc", &TThis::UseQueryPoolForRpc)
        .Default(false);

    registrar.Postprocessor([] (TThis* config) {
        // Instantiate default distributed throttler configs.
        for (auto kind : TEnumTraits<ETabletDistributedThrottlerKind>::GetDomainValues()) {
            if (config->DistributedThrottlers[kind]) {
                continue;
            }

            config->DistributedThrottlers[kind] = New<TDistributedThrottlerConfig>();
            config->DistributedThrottlers[kind]->Mode = GetDistributedThrottledMode(kind);
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void THintManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("replicator_hint_config_fetcher", &TThis::ReplicatorHintConfigFetcher)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

void TTabletNodeConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("forced_rotation_memory_ratio", &TThis::ForcedRotationMemoryRatio)
        .InRange(0.0, 1.0)
        .Default(0.8)
        .Alias("forced_rotations_memory_ratio");

    registrar.Parameter("resource_limits", &TThis::ResourceLimits)
        .DefaultNew();

    registrar.Parameter("snapshots", &TThis::Snapshots)
        .DefaultCtor([] { return New<NHydra::TRemoteSnapshotStoreConfig>(); });
    registrar.Parameter("changelogs", &TThis::Changelogs)
        .DefaultNew();
    registrar.Parameter("hydra_manager", &TThis::HydraManager)
        .DefaultNew();
    registrar.Parameter("election_manager", &TThis::ElectionManager)
        .DefaultNew();
    registrar.Parameter("hive_manager", &TThis::HiveManager)
        .DefaultNew();
    registrar.Parameter("transaction_manager", &TThis::TransactionManager)
        .DefaultNew();
    registrar.Parameter("transaction_supervisor", &TThis::TransactionSupervisor)
        .DefaultCtor([] {
            auto transactionSupervisor = New<TTransactionSupervisorConfig>();
            transactionSupervisor->RpcTimeout = TDuration::Seconds(10);
            return transactionSupervisor;
        });
    registrar.Parameter("tablet_manager", &TThis::TabletManager)
        .DefaultNew();
    registrar.Parameter("store_flusher", &TThis::StoreFlusher)
        .DefaultNew();
    registrar.Parameter("store_compactor", &TThis::StoreCompactor)
        .DefaultNew();
    registrar.Parameter("in_memory_manager", &TThis::InMemoryManager)
        .DefaultNew();
    registrar.Parameter("partition_balancer", &TThis::PartitionBalancer)
        .DefaultNew();
    registrar.Parameter("security_manager", &TThis::SecurityManager)
        .DefaultNew();
    registrar.Parameter("hint_manager", &TThis::HintManager)
        .DefaultNew();
    registrar.Parameter("table_config_manager", &TThis::TableConfigManager)
        .DefaultNew();
    registrar.Parameter("compression_dictionary_builder", &TThis::CompressionDictionaryBuilder)
        .DefaultNew();

    registrar.Parameter("versioned_chunk_meta_cache", &TThis::VersionedChunkMetaCache)
        .DefaultNew();

    registrar.Parameter("throttlers", &TThis::Throttlers)
        .Optional();

    registrar.Parameter("slot_scan_period", &TThis::SlotScanPeriod)
        .Default(TDuration::Seconds(1));

    registrar.Parameter("tablet_snapshot_eviction_timeout", &TThis::TabletSnapshotEvictionTimeout)
        .Default(TDuration::Seconds(5));

    registrar.Parameter("alien_cluster_client_cache_eviction_period", &TThis::AlienClusterClientCacheEvictionPeriod)
        .Default(TDuration::Days(1));

    registrar.Parameter("column_evaluator_cache", &TThis::ColumnEvaluatorCache)
        .DefaultNew();

    registrar.Parameter("master_connector", &TThis::MasterConnector)
        .DefaultNew();

    registrar.Parameter("compression_dictionary_cache", &TThis::CompressionDictionaryCache)
        .DefaultNew();

    registrar.Parameter("replication_card_updates_batcher", &TThis::ChaosReplicationCardUpdatesBatcher)
        .DefaultNew();

    registrar.Parameter("allow_reign_change", &TThis::AllowReignChange)
        .Default(true);

    registrar.Parameter("client_cache", &TThis::ClientCache)
        .DefaultNew();

    registrar.Preprocessor([] (TThis* config) {
        config->VersionedChunkMetaCache->Capacity = 10_GB;
        config->ClientCache->Capacity = 1024;
    });

    registrar.Postprocessor([] (TThis* config) {
        // Instantiate default throttler configs.
        for (auto kind : TEnumTraits<ETabletNodeThrottlerKind>::GetDomainValues()) {
            if (config->Throttlers[kind]) {
                continue;
            }

            switch (kind) {
                case ETabletNodeThrottlerKind::StaticStorePreloadIn:
                case ETabletNodeThrottlerKind::DynamicStoreReadOut:
                    config->Throttlers[kind] = TRelativeThroughputThrottlerConfig::Create(100_MB);
                    break;

                default:
                    config->Throttlers[kind] = New<TRelativeThroughputThrottlerConfig>();
            }
        }

        if (config->InMemoryManager->PreloadThrottler) {
            config->Throttlers[ETabletNodeThrottlerKind::StaticStorePreloadIn] = config->InMemoryManager->PreloadThrottler;
        }

        // COMPAT(akozhikhov): set to false when masters are updated too.
        config->HintManager->ReplicatorHintConfigFetcher->IgnoreConfigAbsence = true;
    });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletNode
