#pragma once

#include "public.h"

#include <yt/yt/server/lib/election/public.h>

#include <yt/yt/server/lib/hydra/config.h>

#include <yt/yt/server/lib/hive/public.h>

#include <yt/yt/server/lib/lsm/compaction_hints.h>

#include <yt/yt/server/lib/tablet_node/public.h>

#include <yt/yt/server/lib/transaction_supervisor/public.h>

#include <yt/yt/ytlib/chaos_client/public.h>

#include <yt/yt/ytlib/distributed_throttler/public.h>

#include <yt/yt/client/misc/workload.h>

#include <yt/yt/library/dynamic_config/public.h>

#include <yt/yt/library/query/base/public.h>

#include <yt/yt/library/re2/public.h>

#include <yt/yt/core/compression/public.h>

#include <yt/yt/core/concurrency/config.h>

#include <yt/yt/core/misc/config.h>

#include <yt/yt/core/rpc/public.h>

#include <yt/yt/core/ytree/polymorphic_yson_struct.h>
#include <yt/yt/core/ytree/yson_struct.h>

namespace NYT::NTabletNode {

////////////////////////////////////////////////////////////////////////////////

struct TTabletHydraManagerConfig
    : public NHydra::TDistributedHydraManagerConfig
{
    NRpc::TResponseKeeperConfigPtr ResponseKeeper;

    REGISTER_YSON_STRUCT(TTabletHydraManagerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTabletHydraManagerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TTransactionManagerConfig
    : public NYTree::TYsonStruct
{
    TDuration MaxTransactionTimeout;
    TDuration BarrierCheckPeriod;
    int MaxAbortedTransactionPoolSize;
    bool RejectIncorrectClockClusterTag;
    i64 MaxParallelTransactionCount;

    REGISTER_YSON_STRUCT(TTransactionManagerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTransactionManagerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TTransactionManagerDynamicConfig
    : public NYTree::TYsonStruct
{
    std::optional<i64> MaxParallelTransactionCount;

    REGISTER_YSON_STRUCT(TTransactionManagerDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTransactionManagerDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TTabletManagerConfig
    : public NYTree::TYsonStruct
{
    i64 PoolChunkSize;

    TDuration PreloadBackoffTime;
    TDuration CompactionBackoffTime;
    TDuration PartitionSplitMergeBackoffTime;
    TDuration FlushBackoffTime;

    TDuration MaxBlockedRowWaitTime;

    NCompression::ECodec ChangelogCodec;

    //! When committing a non-atomic transaction, clients provide timestamps based
    //! on wall clock readings. These timestamps are checked for sanity using the server-side
    //! timestamp estimates.
    TDuration ClientTimestampThreshold;

    int ReplicatorThreadPoolSize;
    TDuration ReplicatorSoftBackoffTime;
    TDuration ReplicatorHardBackoffTime;

    TDuration TabletCellDecommissionCheckPeriod;
    TDuration TabletCellSuspensionCheckPeriod;

    //! Testing option. Time to (synchronously) sleep before sending a hive message to master.
    std::optional<TDuration> SleepBeforePostToMaster;

    REGISTER_YSON_STRUCT(TTabletManagerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTabletManagerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TTabletManagerDynamicConfig
    : public NYTree::TYsonStruct
{
    std::optional<int> ReplicatorThreadPoolSize;

    //! If set, specifies the timeout after which
    //! snapshots with redirection hint may be evicted.
    std::optional<TDuration> ExtendedSnapshotEvictionTimeout;

    //! Timeout for waiting on a smooth movement stage change when a write
    //! arrives at a tablet that is temporarily in read-only stage.
    TDuration WaitOnReadOnlySmoothMovementStageTimeout;

    bool YieldBeforeBuildingLsmActions;

    bool AccountActiveStoreLookupHashTableToTabletStatic;

    REGISTER_YSON_STRUCT(TTabletManagerDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTabletManagerDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TTabletCellWriteManagerDynamicConfig
    : public NYTree::TYsonStruct
{
    //! Testing options.
    //! If set, the write fails with this probability and is not applied.
    std::optional<double> FailureProbabilityBeforeWrite;
    //! If set, the write fails with this probability and is applied.
    std::optional<double> FailureProbabilityAfterWrite;

    //! Compat. See comment in TTabletWriteManager::OnTransactionTransientReset.
    bool DetectTransientTransactionsPerTablet;

    REGISTER_YSON_STRUCT(TTabletCellWriteManagerDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTabletCellWriteManagerDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TTabletHunkLockManagerDynamicConfig
    : public NYTree::TYsonStruct
{
    //! Period of time each hunks store is kept alive after it is no longer referenced.
    TDuration HunkStoreExtraLifeTime;

    TDuration UnlockCheckPeriod;

    REGISTER_YSON_STRUCT(TTabletHunkLockManagerDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTabletHunkLockManagerDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TStoreBackgroundActivityOrchidConfig
    : public NYTree::TYsonStruct
{
    int MaxFailedTaskCount;
    int MaxCompletedTaskCount;

    REGISTER_YSON_STRUCT(TStoreBackgroundActivityOrchidConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStoreBackgroundActivityOrchidConfig)

////////////////////////////////////////////////////////////////////////////////

struct TCompactionHintFetcherConfig
    : public NYTree::TYsonStruct
{
    static const TExponentialBackoffOptions DefaultRetryBackoff;

    NConcurrency::TPeriodicExecutorOptions PeriodicExecutor;
    NConcurrency::TThroughputThrottlerConfigPtr RequestThrottler;
    TExponentialBackoffOptions RetryBackoff;

    REGISTER_YSON_STRUCT(TCompactionHintFetcherConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCompactionHintFetcherConfig)

////////////////////////////////////////////////////////////////////////////////

struct TStoreFlusherConfig
    : public NYTree::TYsonStruct
{
    int ThreadPoolSize;
    int MaxConcurrentFlushes;
    i64 MinForcedFlushDataSize;

    REGISTER_YSON_STRUCT(TStoreFlusherConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStoreFlusherConfig)

////////////////////////////////////////////////////////////////////////////////

struct TStoreFlusherDynamicConfig
    : public NYTree::TYsonStruct
{
    bool Enable;

    //! Fraction of #MemoryLimit when tablets must be forcefully flushed.
    std::optional<double> ForcedRotationMemoryRatio;

    std::optional<int> ThreadPoolSize;
    std::optional<int> MaxConcurrentFlushes;
    std::optional<i64> MinForcedFlushDataSize;

    bool UseQueryPool;

    TStoreBackgroundActivityOrchidConfigPtr Orchid;

    REGISTER_YSON_STRUCT(TStoreFlusherDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStoreFlusherDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TStoreCompactorConfig
    : public NYTree::TYsonStruct
{
    int ThreadPoolSize;
    int MaxConcurrentCompactions;
    int MaxConcurrentPartitionings;

    REGISTER_YSON_STRUCT(TStoreCompactorConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStoreCompactorConfig)

////////////////////////////////////////////////////////////////////////////////

struct TStoreCompactorDynamicConfig
    : public NYTree::TYsonStruct
{
    bool Enable;
    std::optional<int> ThreadPoolSize;
    std::optional<int> MaxConcurrentCompactions;
    std::optional<int> MaxConcurrentPartitionings;

    NLsm::TStoreCompactionHintArray<TCompactionHintFetcherConfigPtr> CompactionHintFetchers;

    i64 MinHashDigestCacheCapacity;

    int MaxCompactionStructuredLogEvents;
    int MaxPartitioningStructuredLogEvents;

    TStoreBackgroundActivityOrchidConfigPtr Orchid;

    // COMPAT(sabdenovch): Deprecate in next release.
    std::optional<std::string> CompactionFairSharePool;
    std::optional<std::string> PartitioningFairSharePool;
    bool UseQueryPool;

    bool ReuseCompactionInvokerForWriterCompression;
    bool ReuseCompactionInvokerForReaderDecompression;

    double StarvingTablesTasksRatio;
    TDuration BackgroundTaskHistoryWindow;

    REGISTER_YSON_STRUCT(TStoreCompactorDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStoreCompactorDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TGlobalStoresUpdateThrottlerConfig
    : public NYTree::TYsonStruct
{
    bool Enable;

    // COMPAT(alexelexa)
    bool EnableFlush;
    bool EnableSweep;

    TDuration RpcTimeout;

    // COMPAT(alexelexa)
    TDuration NoSuchMethodBackoffTime;

    REGISTER_YSON_STRUCT(TGlobalStoresUpdateThrottlerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TGlobalStoresUpdateThrottlerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TStoreTrimmerDynamicConfig
    : public NYTree::TYsonStruct
{
    bool Enable;

    REGISTER_YSON_STRUCT(TStoreTrimmerDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStoreTrimmerDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct THunkChunkSweeperDynamicConfig
    : public NYTree::TYsonStruct
{
    bool Enable;

    REGISTER_YSON_STRUCT(THunkChunkSweeperDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(THunkChunkSweeperDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TInMemoryManagerConfig
    : public NYTree::TYsonStruct
{
    int MaxConcurrentPreloads;
    TDuration InterceptedDataRetentionTime;
    TDuration PingPeriod;
    TDuration ControlRpcTimeout;
    TDuration HeavyRpcTimeout;
    i64 RemoteSendBatchSize;
    TWorkloadDescriptor WorkloadDescriptor;
    // COMPAT(babenko): use /tablet_node/throttlers/static_store_preload_in instead.
    NConcurrency::TRelativeThroughputThrottlerConfigPtr PreloadThrottler;

    bool EnablePreliminaryNetworkThrottling;

    TInMemoryManagerConfigPtr ApplyDynamic(const TInMemoryManagerDynamicConfigPtr& dynamicConfig) const;

    REGISTER_YSON_STRUCT(TInMemoryManagerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TInMemoryManagerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TInMemoryManagerDynamicConfig
    : public NYTree::TYsonStruct
{
    std::optional<int> MaxConcurrentPreloads;
    std::optional<TDuration> InterceptedDataRetentionTime;
    std::optional<TDuration> PingPeriod;
    std::optional<TDuration> ControlRpcTimeout;
    std::optional<TDuration> HeavyRpcTimeout;
    std::optional<i64> RemoteSendBatchSize;
    std::optional<bool> EnablePreliminaryNetworkThrottling;

    REGISTER_YSON_STRUCT(TInMemoryManagerDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TInMemoryManagerDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TPartitionBalancerConfig
    : public NYTree::TYsonStruct
{
    //! Limits the rate (measured in chunks) of location requests issued by all active chunk scrapers.
    NConcurrency::TThroughputThrottlerConfigPtr ChunkLocationThrottler;

    //! Scraps unavailable chunks.
    NChunkClient::TChunkScraperConfigPtr ChunkScraper;

    //! Fetches samples from remote chunks.
    NChunkClient::TFetcherConfigPtr SamplesFetcher;

    //! Minimum number of samples needed for partitioning.
    int MinPartitioningSampleCount;

    //! Maximum number of samples to request for partitioning.
    int MaxPartitioningSampleCount;

    //! Maximum number of concurrent partition samplings.
    int MaxConcurrentSamplings;

    //! Minimum interval between resampling.
    TDuration ResamplingPeriod;

    //! Retry delay after unsuccessful partition balancing.
    TDuration SplitRetryDelay;

    TPartitionBalancerConfigPtr ApplyDynamic(const TPartitionBalancerDynamicConfigPtr& dynamicConfig) const;

    REGISTER_YSON_STRUCT(TPartitionBalancerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPartitionBalancerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TPartitionBalancerDynamicConfig
    : public NYTree::TYsonStruct
{
    bool Enable;

    std::optional<int> MinPartitioningSampleCount;
    std::optional<int> MaxPartitioningSampleCount;
    std::optional<int> MaxConcurrentSamplings;
    std::optional<TDuration> SplitRetryDelay;

    REGISTER_YSON_STRUCT(TPartitionBalancerDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPartitionBalancerDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TMasterConnectorConfig
    : public NYTree::TYsonStruct
{
    //! Period between consequent tablet node heartbeats.
    TDuration HeartbeatPeriod;

    //! Splay for tablet node heartbeats.
    TDuration HeartbeatPeriodSplay;

    NConcurrency::TRetryingPeriodicExecutorOptions HeartbeatExecutor;

    //! Timeout of the tablet node heartbeat RPC request.
    TDuration HeartbeatTimeout;

    REGISTER_YSON_STRUCT(TMasterConnectorConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMasterConnectorConfig)

////////////////////////////////////////////////////////////////////////////////

struct TMasterConnectorDynamicConfig
    : public NYTree::TYsonStruct
{
    std::optional<NConcurrency::TRetryingPeriodicExecutorOptions> HeartbeatExecutor;

    //! Timeout of the tablet node heartbeat RPC request.
    TDuration HeartbeatTimeout;

    REGISTER_YSON_STRUCT(TMasterConnectorDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMasterConnectorDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TResourceLimitsConfig
    : public NYTree::TYsonStruct
{
    //! Maximum number of Tablet Managers to run.
    int Slots;

    //! Maximum amount of memory static tablets (i.e. "in-memory tables") are allowed to occupy.
    i64 TabletStaticMemory;

    //! Maximum amount of memory dynamics tablets are allowed to occupy.
    i64 TabletDynamicMemory;

    REGISTER_YSON_STRUCT(TResourceLimitsConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TResourceLimitsConfig)

////////////////////////////////////////////////////////////////////////////////

struct TBackupManagerDynamicConfig
    : public NYTree::TYsonStruct
{
    TDuration CheckpointFeasibilityCheckBatchPeriod;
    TDuration CheckpointFeasibilityCheckBackoff;

    REGISTER_YSON_STRUCT(TBackupManagerDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBackupManagerDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TStatisticsReporterConfig
    : public NYTree::TYsonStruct
{
    bool Enable;
    int MaxTabletsPerTransaction;
    TDuration ReportBackoffTime;
    TDuration WriteTimeout;
    NYPath::TYPath TablePath;

    NConcurrency::TPeriodicExecutorOptions PeriodicOptions;

    REGISTER_YSON_STRUCT(TStatisticsReporterConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStatisticsReporterConfig)

////////////////////////////////////////////////////////////////////////////////

struct TOverloadReporterConfig
    : public NYTree::TYsonStruct
{
    bool Enable;
    i64 MaxEvaluatorCacheSize;
    NConcurrency::TPeriodicExecutorOptions PeriodicExecutor;

    REGISTER_YSON_STRUCT(TOverloadReporterConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TOverloadReporterConfig);

////////////////////////////////////////////////////////////////////////////////

struct TRowCacheControllerDynamicConfig
    : public NYTree::TYsonStruct
{
    bool Enabled;
    TDuration Period;
    i64 MemoryLimitGapInBytes;
    double MemoryLimitGapFraction;
    double RotationMemoryThreshold;
    bool AllowFillingAvailableMemory;

    REGISTER_YSON_STRUCT(TRowCacheControllerDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TRowCacheControllerDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TErrorManagerConfig
    : public NYTree::TYsonStruct
{
    TDuration DeduplicationCacheTimeout;
    TDuration ErrorExpirationTimeout;
    TDuration LogNoContextInterval;

    REGISTER_YSON_STRUCT(TErrorManagerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TErrorManagerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TMediumThrottlersConfig
    : public NYTree::TYsonStruct
{
    bool EnableChangelogThrottling;
    bool EnableBlobThrottling;

    // Defines throttling time as a fraction of the request timeout.
    double ThrottleTimeoutFraction;
    // Max allowed throttling time for a request.
    TDuration MaxThrottlingTime;

    REGISTER_YSON_STRUCT(TMediumThrottlersConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMediumThrottlersConfig);

////////////////////////////////////////////////////////////////////////////////

struct TCompressionDictionaryBuilderConfig
    : public NYTree::TYsonStruct
{
    int ThreadPoolSize;
    int MaxConcurrentBuildTasks;

    REGISTER_YSON_STRUCT(TCompressionDictionaryBuilderConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCompressionDictionaryBuilderConfig)

////////////////////////////////////////////////////////////////////////////////

struct TCompressionDictionaryBuilderDynamicConfig
    : public NYTree::TYsonStruct
{
    bool Enable;

    std::optional<int> ThreadPoolSize;
    std::optional<int> MaxConcurrentBuildTasks;

    REGISTER_YSON_STRUCT(TCompressionDictionaryBuilderDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCompressionDictionaryBuilderDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TSmoothMovementTrackerTestingConfig
    : public NYTree::TYsonStruct
{
    THashMap<ESmoothMovementStage, TDuration> DelayAfterStageAtSource;
    THashMap<ESmoothMovementStage, TDuration> DelayAfterStageAtTarget;

    REGISTER_YSON_STRUCT(TSmoothMovementTrackerTestingConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSmoothMovementTrackerTestingConfig)

////////////////////////////////////////////////////////////////////////////////

struct TSmoothMovementTrackerDynamicConfig
    : public NYTree::TYsonStruct
{
    TSmoothMovementTrackerTestingConfigPtr Testing;

    TDuration PreloadWaitTimeout;

    TDuration SourceTabletSnapshotEvictionTimeout;

    TDuration BarrierTransactionAbortDelay;

    REGISTER_YSON_STRUCT(TSmoothMovementTrackerDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSmoothMovementTrackerDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TUserBanDynamicConfig
    : public NYTree::TYsonStruct
{
    std::string BanMessage;
    NRe2::TRe2Ptr BannedUserRegex;
    std::optional<double> FailureProbability;
    THashSet<std::string> AllowedUsers;

    REGISTER_YSON_STRUCT(TUserBanDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TUserBanDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TTestingTabletNodeDynamicConfig
    : public NYTree::TYsonStructLite
{
    // Overrides tablet reign. Should only be used in tests.
    NHydra::TReign ReignOverride;

    REGISTER_YSON_STRUCT_LITE(TTestingTabletNodeDynamicConfig)

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

struct TTabletNodeDynamicConfig
    : public NYTree::TYsonStruct
{
    //! Maximum number of Tablet Managers to run.
    //! If set, overrides corresponding value in TResourceLimitsConfig.
    // COMPAT(gritukan): Drop optional.
    std::optional<int> Slots;

    TTabletManagerDynamicConfigPtr TabletManager;
    TTransactionManagerDynamicConfigPtr TransactionManager;

    TTabletCellWriteManagerDynamicConfigPtr TabletCellWriteManager;

    TTabletHunkLockManagerDynamicConfigPtr HunkLockManager;

    TEnumIndexedArray<ETabletNodeThrottlerKind, NConcurrency::TRelativeThroughputThrottlerConfigPtr> Throttlers;

    TEnumIndexedArray<ETabletDistributedThrottlerKind, NDistributedThrottler::TDistributedThrottlerConfigPtr> DistributedThrottlers;

    TStoreCompactorDynamicConfigPtr StoreCompactor;
    TStoreFlusherDynamicConfigPtr StoreFlusher;
    TStoreTrimmerDynamicConfigPtr StoreTrimmer;
    THunkChunkSweeperDynamicConfigPtr HunkChunkSweeper;
    TPartitionBalancerDynamicConfigPtr PartitionBalancer;
    TInMemoryManagerDynamicConfigPtr InMemoryManager;
    TCompressionDictionaryBuilderDynamicConfigPtr CompressionDictionaryBuilder;
    TGlobalStoresUpdateThrottlerConfigPtr GlobalStoresUpdateThrottler;

    TSlruCacheDynamicConfigPtr VersionedChunkMetaCache;

    NQueryClient::TColumnEvaluatorCacheDynamicConfigPtr ColumnEvaluatorCache;

    bool EnableStructuredLogger;
    TDuration FullStructuredTabletHeartbeatPeriod;
    TDuration IncrementalStructuredTabletHeartbeatPeriod;

    // COMPAT(ifsmirnov): YT-29282, migrate to TablePath and remove.
    // Controls the exported label of tables with profiling_mode=tag:
    // "table_tag", "table_path" or both.
    EProfilingTagExportMode ProfilingTagExportMode;

    TMasterConnectorDynamicConfigPtr MasterConnector;
    TSecurityManagerDynamicConfigPtr SecurityManager;
    TBackupManagerDynamicConfigPtr BackupManager;
    TSmoothMovementTrackerDynamicConfigPtr SmoothMovementTracker;

    TUserBanDynamicConfigPtr UserBan;

    NRpc::TOverloadControllerConfigPtr OverloadController;

    TStatisticsReporterConfigPtr StatisticsReporter;
    TOverloadReporterConfigPtr OverloadReporter;

    TErrorManagerConfigPtr ErrorManager;

    TRowCacheControllerDynamicConfigPtr RowCacheController;

    bool EnableChunkFragmentReaderThrottling;

    TMediumThrottlersConfigPtr MediumThrottlers;

    TSlruCacheDynamicConfigPtr CompressionDictionaryCache;

    bool EnableChangelogNetworkUsageAccounting;
    bool EnableCollocatedDatNodeThrottling;
    bool EnableSnapshotNetworkThrottling;

    NChaosClient::TChaosReplicationCardUpdatesBatcherDynamicConfigPtr ChaosReplicationCardUpdatesBatcher;

    TSlruCacheDynamicConfigPtr ClientCache;

    bool UseQueryPoolForBusXfer;
    bool UseQueryPoolForRpc;

    TTestingTabletNodeDynamicConfig Testing;

    REGISTER_YSON_STRUCT(TTabletNodeDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTabletNodeDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct THintManagerConfig
    : public NYTree::TYsonStruct
{
    NDynamicConfig::TDynamicConfigManagerConfigPtr ReplicatorHintConfigFetcher;

    REGISTER_YSON_STRUCT(THintManagerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(THintManagerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TTabletNodeConfig
    : public NYTree::TYsonStruct
{
    // TODO(ifsmirnov): drop in favour of dynamic config.
    double ForcedRotationMemoryRatio;

    //! Limits resources consumed by tablets.
    TResourceLimitsConfigPtr ResourceLimits;

    //! Remote by default, can be set to local.
    NHydra::TSnapshotStoreConfigBasePtr Snapshots;

    //! Remote changelogs.
    NHydra::TRemoteChangelogStoreConfigPtr Changelogs;

    //! Generic configuration for all Hydra instances.
    TTabletHydraManagerConfigPtr HydraManager;

    NElection::TDistributedElectionManagerConfigPtr ElectionManager;

    //! Generic configuration for all Hive instances.
    NHiveServer::THiveManagerConfigPtr HiveManager;

    TTransactionManagerConfigPtr TransactionManager;
    NTransactionSupervisor::TTransactionSupervisorConfigPtr TransactionSupervisor;

    TTabletManagerConfigPtr TabletManager;
    TStoreFlusherConfigPtr StoreFlusher;
    TStoreCompactorConfigPtr StoreCompactor;
    TInMemoryManagerConfigPtr InMemoryManager;
    TPartitionBalancerConfigPtr PartitionBalancer;
    TSecurityManagerConfigPtr SecurityManager;
    THintManagerConfigPtr HintManager;
    NDynamicConfig::TDynamicConfigManagerConfigPtr TableConfigManager;
    TCompressionDictionaryBuilderConfigPtr CompressionDictionaryBuilder;

    //! Cache for versioned chunk metas.
    TSlruCacheConfigPtr VersionedChunkMetaCache;

    //! Configuration for various Tablet Node throttlers.
    TEnumIndexedArray<ETabletNodeThrottlerKind, NConcurrency::TRelativeThroughputThrottlerConfigPtr> Throttlers;

    //! Interval between slots examination.
    TDuration SlotScanPeriod;

    //! Time to keep retired tablet snapshots hoping for a rapid Hydra restart.
    TDuration TabletSnapshotEvictionTimeout;

    //! Interval between terminated cached clients evictions in per cluster client cache.
    TDuration AlienClusterClientCacheEvictionPeriod;

    //! Column evaluator used for handling tablet writes.
    NQueryClient::TColumnEvaluatorCacheConfigPtr ColumnEvaluatorCache;

    TMasterConnectorConfigPtr MasterConnector;

    TSlruCacheConfigPtr CompressionDictionaryCache;

    //! Per node chaos replication progress update batcher
    NChaosClient::TChaosReplicationCardUpdatesBatcherConfigPtr ChaosReplicationCardUpdatesBatcher;

    //! Used for local mode. If false, node will crash when recovering
    //! a tablet cell from the different reign.
    bool AllowReignChange;

    TSlruCacheConfigPtr ClientCache;

    REGISTER_YSON_STRUCT(TTabletNodeConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTabletNodeConfig)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletNode
