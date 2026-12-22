#pragma once

#include "public.h"
#include "tablet_profiling_base.h"

#include "yt/yt/library/profiling/sensor.h"

#include <yt/yt/server/lib/misc/profiling_helpers.h>

#include <yt/yt/server/lib/lsm/public.h>

#include <yt/yt/ytlib/table_client/hunks.h>
#include <yt/yt/ytlib/table_client/performance_counters.h>
#include <yt/yt/ytlib/table_client/versioned_chunk_reader.h>

#include <yt/yt/ytlib/chunk_client/public.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_statistics.h>

#include <yt/yt/client/chunk_client/data_statistics.h>

#include <yt/yt/core/profiling/public.h>

#include <library/cpp/yt/misc/enum.h>

namespace NYT::NTabletNode {

////////////////////////////////////////////////////////////////////////////////

struct TKeyFilterCounters
{
    TKeyFilterCounters() = default;

    explicit TKeyFilterCounters(const NProfiling::TProfiler& profiler);

    NProfiling::TCounter InputKeyCount;
    NProfiling::TCounter FilteredOutKeyCount;
    NProfiling::TCounter FalsePositiveKeyCount;
};

struct TLookupCounters
{
    TLookupCounters() = default;

    TLookupCounters(
        const NProfiling::TProfiler& tabletProfiler,
        const NProfiling::TProfiler& mediumProfiler,
        const NProfiling::TProfiler& mediumHistogramProfiler,
        const NTableClient::TTableSchemaPtr& schema);

    NProfiling::TCounter CacheHits;
    NProfiling::TCounter CacheOutdated;
    NProfiling::TCounter CacheMisses;
    NProfiling::TCounter CacheInserts;

    NProfiling::TCounter RowCount;
    NProfiling::TCounter MissingRowCount;
    NProfiling::TCounter DataWeight;
    TEnumIndexedArray<NTableClient::EDataSource, NProfiling::TCounter> UnmergedRowCount;
    TEnumIndexedArray<NTableClient::EDataSource, NProfiling::TCounter> UnmergedDataWeight;
    NProfiling::TCounter WastedUnmergedDataWeight;

    NProfiling::TTimeCounter CpuTime;
    NProfiling::TTimeCounter WastedCpuTime;
    NProfiling::TTimeCounter DecompressionCpuTime;
    NYT::NProfiling::TEventTimer LookupDuration;

    NProfiling::TCounter RetryCount;

    NChunkClient::TChunkReaderStatisticsCounters ChunkReaderStatisticsCounters;

    NTableClient::THunkChunkReaderCounters HunkChunkReaderCounters;

    TKeyFilterCounters KeyFilterCounters;

    NYT::NProfiling::TEventTimer WaitOnBlockedRowDuration;
};

////////////////////////////////////////////////////////////////////////////////

struct TRangeFilterCounters
{
    TRangeFilterCounters() = default;

    explicit TRangeFilterCounters(const NProfiling::TProfiler& profiler);

    NProfiling::TCounter InputRangeCount;
    NProfiling::TCounter FilteredOutRangeCount;
    NProfiling::TCounter FalsePositiveRangeCount;
};

struct TSelectRowsCounters
{
    TSelectRowsCounters() = default;

    TSelectRowsCounters(
        const NProfiling::TProfiler& tabletProfiler,
        const NProfiling::TProfiler& mediumProfiler,
        const NProfiling::TProfiler& mediumHistogramProfiler,
        const NTableClient::TTableSchemaPtr& schema);

    NProfiling::TCounter RowCount;
    NProfiling::TCounter MissingRowCount;
    NProfiling::TCounter DataWeight;
    NProfiling::TCounter UnmergedRowCount;
    NProfiling::TCounter UnmergedDataWeight;
    NProfiling::TCounter WastedUnmergedDataWeight;
    NProfiling::TCounter ConcurrentStoreRotateErrors;

    NProfiling::TTimeCounter CpuTime;
    NProfiling::TTimeCounter DecompressionCpuTime;
    NYT::NProfiling::TEventTimer SelectDuration;

    TRangeFilterCounters RangeFilterCounters;
    TKeyFilterCounters KeyFilterCounters;

    NChunkClient::TChunkReaderStatisticsCounters ChunkReaderStatisticsCounters;
    NTableClient::THunkChunkReaderCounters HunkChunkReaderCounters;

    NProfiling::TCounter CacheHits;
    NProfiling::TCounter CacheOutdated;
    NProfiling::TCounter CacheMisses;
    NProfiling::TCounter CacheInserts;

    NProfiling::TEventTimer WaitOnBlockedRowDuration;
};

////////////////////////////////////////////////////////////////////////////////

struct TPullRowsCounters
{
    TPullRowsCounters() = default;

    explicit TPullRowsCounters(const NProfiling::TProfiler& profiler);

    NProfiling::TCounter DataWeight;
    NProfiling::TCounter RowCount;
    NProfiling::TCounter WastedRowCount;
    NChunkClient::TChunkReaderStatisticsCounters ChunkReaderStatisticsCounters;
    NProfiling::TCounter MemoryUsage;
};

////////////////////////////////////////////////////////////////////////////////

struct TFetchTableRowsCounters
{
    TFetchTableRowsCounters() = default;

    TFetchTableRowsCounters(
        const NProfiling::TProfiler& profiler,
        const NProfiling::TProfiler& mediumProfiler,
        const NProfiling::TProfiler& mediumHistogramProfiler,
        const NTableClient::TTableSchemaPtr& schema);

    NProfiling::TCounter DataWeight;
    NProfiling::TCounter RowCount;

    NChunkClient::TChunkReaderStatisticsCounters ChunkReaderStatisticsCounters;
    NTableClient::THunkChunkReaderCounters HunkChunkReaderCounters;
};

////////////////////////////////////////////////////////////////////////////////

struct TTablePullerCounters
{
    TTablePullerCounters() = default;

    explicit TTablePullerCounters(const NProfiling::TProfiler& profiler);

    NProfiling::TCounter DataWeight;
    NProfiling::TCounter RowCount;
    NProfiling::TCounter ErrorCount;
    NProfiling::TEventTimer PullRowsTime;
    NProfiling::TEventTimer WriteTime;
    NProfiling::TTimeGauge LagTime;
    NProfiling::TEventTimer ThrottleTime;
    NProfiling::TEventTimer RelativeThrottlerThrottleTime;
    NProfiling::TCounter MemoryUsage;
    NProfiling::TCounter FatalErrorCount;
};

////////////////////////////////////////////////////////////////////////////////

struct TWriteCounters
{
    TWriteCounters() = default;

    explicit TWriteCounters(const NProfiling::TProfiler& profiler);

    NProfiling::TCounter RowCount;
    NProfiling::TCounter DataWeight;
    NProfiling::TCounter BulkInsertRowCount;
    NProfiling::TCounter BulkInsertDataWeight;
    NProfiling::TEventTimer ValidateResourceWallTime;
    NProfiling::TEventTimer WaitOnBlockedRowDuration;
};

////////////////////////////////////////////////////////////////////////////////

struct TCommitCounters
{
    TCommitCounters() = default;

    explicit TCommitCounters(const NProfiling::TProfiler& profiler);

    NProfiling::TCounter RowCount;
    NProfiling::TCounter DataWeight;
};

////////////////////////////////////////////////////////////////////////////////

struct TRemoteDynamicStoreReadCounters
{
    TRemoteDynamicStoreReadCounters() = default;

    explicit TRemoteDynamicStoreReadCounters(const NProfiling::TProfiler& profiler);

    NProfiling::TCounter RowCount;
    NProfiling::TCounter DataWeight;
    NProfiling::TTimeCounter CpuTime;
    NProfiling::TSummary SessionRowCount;
    NProfiling::TSummary SessionDataWeight;
    NProfiling::TEventTimer SessionWallTime;
};

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EChunkReadProfilingMethod,
    (Preload)
    (Partitioning)
    (Compaction)
    (DictionaryBuilding)
);

struct TChunkReadCounters
{
    TChunkReadCounters() = default;

    TChunkReadCounters(
        const NProfiling::TProfiler& profiler,
        const NTableClient::TTableSchemaPtr& schema);

    NProfiling::TCounter CompressedDataSize;
    NProfiling::TCounter UnmergedDataWeight;
    NProfiling::TTimeCounter DecompressionCpuTime;

    NChunkClient::TChunkReaderStatisticsCounters ChunkReaderStatisticsCounters;
    NTableClient::THunkChunkReaderCounters HunkChunkReaderCounters;
};

DEFINE_ENUM(EChunkWriteProfilingMethod,
    (StoreFlush)
    (Partitioning)
    (Compaction)
    (DictionaryBuilding)
);

struct TChunkWriteCounters
{
    TChunkWriteCounters() = default;

    TChunkWriteCounters(
        const NProfiling::TProfiler& profiler,
        const NTableClient::TTableSchemaPtr& schema);

    NChunkClient::TChunkWriterCounters ChunkWriterCounters;
    NTableClient::THunkChunkWriterCounters HunkChunkWriterCounters;
};

////////////////////////////////////////////////////////////////////////////////

struct TTabletSizeMetrics
{
    i64 DataWeight = 0;
    i64 UncompressedDataSize = 0;
    i64 CompressedDataSize = 0;
    i64 RowCount = 0;
    i64 ChunkCount = 0;
    i64 HunkCount = 0;
    i64 TotalHunkLength = 0;
    i64 HunkChunkCount = 0;
};

struct TTabletCounters
{
    TTabletCounters() = default;

    explicit TTabletCounters(const NProfiling::TProfiler& profiler);

    NProfiling::TGauge OverlappingStoreCount;
    NProfiling::TGauge EdenStoreCount;
    NProfiling::TGauge DataWeight;
    NProfiling::TGauge UncompressedDataSize;
    NProfiling::TGauge CompressedDataSize;
    NProfiling::TGauge RowCount;
    NProfiling::TGauge ChunkCount;
    NProfiling::TGauge HunkCount;
    NProfiling::TGauge TotalHunkLength;
    NProfiling::TGauge HunkChunkCount;
    NProfiling::TGauge TabletCount;
};

////////////////////////////////////////////////////////////////////////////////

struct TReplicaCounters
{
    TReplicaCounters() = default;

    TReplicaCounters(
        const NProfiling::TProfiler& profiler,
        NTabletClient::ETableReplicaMode mode);

    void SetMode(NTabletClient::ETableReplicaMode mode);

    NProfiling::TGauge SyncReplicaCount;
    NProfiling::TGauge AsyncReplicaCount;

    NProfiling::TGauge LagRowCount;
    NProfiling::TTimeGauge LagTime;

    NProfiling::TEventTimer ReplicationThrottleTime;
    NProfiling::TEventTimer ReplicationTransactionStartTime;
    NProfiling::TEventTimer ReplicationTransactionCommitTime;
    NProfiling::TEventTimer ReplicationRowsReadTime;
    NProfiling::TEventTimer ReplicationRowsWriteTime;
    NProfiling::TSummary ReplicationBatchRowCount;
    NProfiling::TSummary ReplicationBatchDataWeight;

    NProfiling::TCounter ReplicationRowCount;
    NProfiling::TCounter ReplicationDataWeight;
    NProfiling::TCounter ReplicationErrorCount;
    NProfiling::TCounter ReplicationBytesThrottled;

    NChunkClient::TChunkReaderStatisticsCounters ChunkReaderStatisticsCounters;
};

////////////////////////////////////////////////////////////////////////////////

struct TQueryServiceCounters
{
    TQueryServiceCounters() = default;

    explicit TQueryServiceCounters(const NProfiling::TProfiler& profiler);

    NServer::TMethodCounters Execute;
    NServer::TMethodCounters Multiread;
    NServer::TMethodCounters PullRows;
    NServer::TMethodCounters FetchTableRows;
};

struct TTabletServiceCounters
{
    TTabletServiceCounters() = default;

    explicit TTabletServiceCounters(const NProfiling::TProfiler& profiler);

    NServer::TMethodCounters Write;
};

////////////////////////////////////////////////////////////////////////////////

struct TStoreRotationCounters
{
    TStoreRotationCounters() = default;

    explicit TStoreRotationCounters(const NProfiling::TProfiler& profiler);

    NProfiling::TCounter RotationCount;
    NProfiling::TSummary RotatedRowCount;
    NProfiling::TSummary RotatedMemoryUsage;
};

struct TStoreCompactionCounterGroup
{
    TStoreCompactionCounterGroup() = default;

    explicit TStoreCompactionCounterGroup(const NProfiling::TProfiler& profiler);

    NProfiling::TCounter InDataWeight;
    NProfiling::TCounter OutDataWeight;
    NProfiling::TCounter InStoreCount;
    NProfiling::TCounter OutStoreCount;
};

struct TStoreCompactionCounters
{
    TStoreCompactionCounters() = default;

    explicit TStoreCompactionCounters(const NProfiling::TProfiler& profiler);

    TStoreCompactionCounterGroup StoreChunks;

    TStoreCompactionCounterGroup HunkChunks;
    TEnumIndexedArray<NLsm::EHunkCompactionReason, NProfiling::TCounter> InHunkChunkCountByReason;
};

struct TPartitionBalancingCounters
{
    TPartitionBalancingCounters() = default;

    explicit TPartitionBalancingCounters(const NProfiling::TProfiler& profiler);

    NProfiling::TCounter PartitionSplits;
    NProfiling::TCounter PartitionMerges;
};

class TLsmCounters
{
public:
    TLsmCounters() = default;

    explicit TLsmCounters(const NProfiling::TProfiler& profiler);

    void ProfileRotation(NLsm::EStoreRotationReason reason, i64 rowCount, i64 memoryUsage);

    void ProfileCompaction(
        NLsm::EStoreCompactionReason reason,
        TEnumIndexedArray<NLsm::EHunkCompactionReason, i64> hunkChunkCountByReason,
        bool isEden,
        const NChunkClient::NProto::TDataStatistics& readerStatistics,
        const NChunkClient::NProto::TDataStatistics& writerStatistics,
        const NTableClient::IHunkChunkReaderStatisticsPtr& hunkChunkReaderStatistics,
        const NChunkClient::NProto::TDataStatistics& hunkChunkWriterStatistics,
        i64 hunkChunkWriterDataWeight);

    void ProfilePartitioning(
        NLsm::EStoreCompactionReason reason,
        TEnumIndexedArray<NLsm::EHunkCompactionReason, i64> hunkChunkCountByReason,
        const NChunkClient::NProto::TDataStatistics& readerStatistics,
        const NChunkClient::NProto::TDataStatistics& writerStatistics,
        const NTableClient::IHunkChunkReaderStatisticsPtr& hunkChunkReaderStatistics,
        const NChunkClient::NProto::TDataStatistics& hunkChunkWriterStatistics,
        i64 hunkChunkWriterDataWeight);

    void ProfilePartitionSplit();
    void ProfilePartitionMerge();

private:
    TEnumIndexedArray<
        NLsm::EStoreRotationReason,
        TStoreRotationCounters> RotationCounters_;

    // Counters[reason][eden][compaction/partitioning].
    TEnumIndexedArray<
        NLsm::EStoreCompactionReason,
        std::array<
            TEnumIndexedArray<
                NLsm::EStoreCompactorActivityKind,
                TStoreCompactionCounters>, 2>> CompactionCounters_;

    TPartitionBalancingCounters PartitionBalancingCounters_;

    void DoProfileCompaction(
        TStoreCompactionCounters* counters,
        const NChunkClient::NProto::TDataStatistics& readerStatistics,
        const NChunkClient::NProto::TDataStatistics& writerStatistics,
        const NTableClient::IHunkChunkReaderStatisticsPtr& hunkChunkReaderStatistics,
        const NChunkClient::NProto::TDataStatistics& hunkChunkWriterStatistics,
        i64 hunkChunkWriterDataWeight,
        TEnumIndexedArray<NLsm::EHunkCompactionReason, i64> hunkChunkCountByReason);
};

struct TSmoothMovementCounters
{
    TSmoothMovementCounters() = default;

    explicit TSmoothMovementCounters(const NProfiling::TProfiler& profiler);

    // Stage times are profiled at smooth movement source and denote the time
    // of the corresponding stage.
    // Switch time is profiled at target and denotes the time between the moment
    // when TReqSwitchServant mutation is sent by source and the moment when
    // it arrives at target.
    TEnumIndexedArray<ESmoothMovementStage, NProfiling::TEventTimer> StageTime;
    NProfiling::TEventTimer SwitchTime;
};

////////////////////////////////////////////////////////////////////////////////

using TChunkWriteCountersVector = TEnumIndexedArray<
    EChunkWriteProfilingMethod,
    std::array<std::optional<TChunkWriteCounters>, 2>>;

using TChunkReadCountersVector = TEnumIndexedArray<
    EChunkReadProfilingMethod,
    std::array<std::optional<TChunkReadCounters>, 2>>;

using TTabletDistributedThrottlerTimersVector = TEnumIndexedArray<
    ETabletDistributedThrottlerKind,
    std::optional<NProfiling::TEventTimer>>;

using TTabletDistributedThrottlerCounters = TEnumIndexedArray<
    ETabletDistributedThrottlerKind,
    std::optional<NProfiling::TCounter>>;

class TTableProfiler
    : public TRefCounted
{
public:
    TTableProfiler() = default;

    TTableProfiler(
        const NProfiling::TProfiler& tableProfiler,
        const NProfiling::TProfiler& diskProfiler,
        const NProfiling::TProfiler& mediumProfiler,
        const NProfiling::TProfiler& mediumHistogramProfiler,
        NTableClient::TTableSchemaPtr schema);

    static TTableProfilerPtr GetDisabled();

    TTabletCounters GetTabletCounters();

    TQueryServiceCounters* GetQueryServiceCounters(const std::optional<std::string>& userTag);
    TTabletServiceCounters* GetTabletServiceCounters(const std::optional<std::string>& userTag);

    TLookupCounters* GetLookupCounters(const std::optional<std::string>& userTag);
    TWriteCounters* GetWriteCounters(const std::optional<std::string>& userTag);
    TCommitCounters* GetCommitCounters(const std::optional<std::string>& userTag);
    TSelectRowsCounters* GetSelectRowsCounters(const std::optional<std::string>& userTag);
    TRemoteDynamicStoreReadCounters* GetRemoteDynamicStoreReadCounters(const std::optional<std::string>& userTag);
    TPullRowsCounters* GetPullRowsCounters(const std::optional<std::string>& userTag);
    TFetchTableRowsCounters* GetFetchTableRowsCounters(const std::optional<std::string>& userTag);

    TReplicaCounters GetReplicaCounters(
        const std::string& cluster,
        NTabletClient::ETableReplicaMode mode);

    TTablePullerCounters* GetTablePullerCounters();
    TChunkWriteCounters* GetWriteCounters(EChunkWriteProfilingMethod method, bool failed);
    TChunkReadCounters* GetReadCounters(EChunkReadProfilingMethod method, bool failed);
    NProfiling::TEventTimer* GetThrottlerTimer(ETabletDistributedThrottlerKind kind);
    NProfiling::TCounter* GetThrottlerCounter(ETabletDistributedThrottlerKind kind);
    TLsmCounters* GetLsmCounters();
    TSmoothMovementCounters* GetSmoothMovementCounters();

    const NProfiling::TProfiler& GetProfiler() const;

private:
    const bool Disabled_ = true;
    const NProfiling::TProfiler Profiler_;
    const NProfiling::TProfiler MediumProfiler_;
    const NProfiling::TProfiler MediumHistogramProfiler_;
    const NProfiling::TProfiler DiskProfiler_;
    const NTableClient::TTableSchemaPtr Schema_;

    TUserTaggedCounter<TQueryServiceCounters> QueryServiceCounters_;
    TUserTaggedCounter<TTabletServiceCounters> TabletServiceCounters_;

    TUserTaggedCounter<TLookupCounters> LookupCounters_;
    TUserTaggedCounter<TWriteCounters> WriteCounters_;
    TUserTaggedCounter<TCommitCounters> CommitCounters_;
    TUserTaggedCounter<TSelectRowsCounters> SelectRowsCounters_;
    TUserTaggedCounter<TRemoteDynamicStoreReadCounters> DynamicStoreReadCounters_;
    TUserTaggedCounter<TPullRowsCounters> PullRowsCounters_;
    TUserTaggedCounter<TFetchTableRowsCounters> FetchTableRowsCounters_;

    std::optional<TTablePullerCounters> TablePullerCounters_;
    TChunkWriteCountersVector ChunkWriteCounters_;
    TChunkReadCountersVector ChunkReadCounters_;
    TTabletDistributedThrottlerTimersVector ThrottlerWaitTimers_;
    TTabletDistributedThrottlerCounters ThrottlerCounters_;
    std::optional<TLsmCounters> LsmCounters_;
    std::optional<TSmoothMovementCounters> SmoothMovementCounters_;

    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, SpinLock_);

    template <class TCounter, class TCallback = std::monostate>
    TCounter* GetOrCreateCounter(std::optional<TCounter>* counter, TCallback&& callback = {});
};

DEFINE_REFCOUNTED_TYPE(TTableProfiler)

////////////////////////////////////////////////////////////////////////////////

class TWriterProfiler
    : public TRefCounted
{
public:
    TWriterProfiler() = default;

    void Profile(
        const TTabletSnapshotPtr& tabletSnapshot,
        EChunkWriteProfilingMethod method,
        bool failed);

    void Update(const NChunkClient::IMultiChunkWriterPtr& writer);
    void Update(const NChunkClient::IChunkWriterBasePtr& writer);
    void Update(
        const NTableClient::IHunkChunkPayloadWriterPtr& hunkChunkWriter,
        const NTableClient::IHunkChunkWriterStatisticsPtr& hunkChunkWriterStatistics);

private:
    NChunkClient::NProto::TDataStatistics DataStatistics_;
    NChunkClient::TCodecStatistics CodecStatistics_;

    NChunkClient::NProto::TDataStatistics HunkChunkDataStatistics_;
    NTableClient::IHunkChunkWriterStatisticsPtr HunkChunkWriterStatistics_;
};

DEFINE_REFCOUNTED_TYPE(TWriterProfiler)

////////////////////////////////////////////////////////////////////////////////

class TReaderProfiler
    : public TRefCounted
{
public:
    TReaderProfiler() = default;

    void Profile(
        const TTabletSnapshotPtr& tabletSnapshot,
        EChunkReadProfilingMethod method,
        bool failed);

    void Update(
        const NTableClient::IVersionedReaderPtr& reader,
        const NChunkClient::TChunkReaderStatisticsPtr& chunkReaderStatistics,
        const NTableClient::IHunkChunkReaderStatisticsPtr& hunkChunkReaderStatistics);

    void SetCompressedDataSize(i64 compressedDataSize);
    void SetCodecStatistics(const NChunkClient::TCodecStatistics& codecStatistics);
    void SetChunkReaderStatistics(const NChunkClient::TChunkReaderStatisticsPtr& chunkReaderStatistics);

private:
    NChunkClient::NProto::TDataStatistics DataStatistics_;
    NChunkClient::TCodecStatistics CodecStatistics_;

    NChunkClient::TChunkReaderStatisticsPtr ChunkReaderStatistics_;
    NTableClient::IHunkChunkReaderStatisticsPtr HunkChunkReaderStatistics_;
};

DEFINE_REFCOUNTED_TYPE(TReaderProfiler)

////////////////////////////////////////////////////////////////////////////////

class TBulkInsertProfiler
{
public:
    explicit TBulkInsertProfiler(TTablet* tablet);

    ~TBulkInsertProfiler();

    void Update(const IStorePtr& store);

private:
    const TWriteCounters* const Counters_;
    i64 RowCount_ = 0;
    i64 DataWeight_ = 0;
};

////////////////////////////////////////////////////////////////////////////////

NProfiling::TEventTimer GetWaitOnBlockedRowTimer(
    const TTableProfilerPtr& tableProfiler,
    NTableClient::EInitialQueryKind initialQueryKind);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletNode
