#pragma once

#include "public.h"

#include <yt/yt/ytlib/chunk_client/public.h>

#include <yt/yt/client/misc/public.h>

#include <yt/yt/core/misc/ema_counter.h>

namespace NYT::NTableClient {

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EDataSource,
    (DynamicStore)
    (ChunkStore)
);

////////////////////////////////////////////////////////////////////////////////

struct TPerformanceCountersEma
{
    // Heartbeats report live events without restored history.
    std::atomic<i64> Counter = 0;
    i64 RestoredCount = 0;
    TEmaCounter<i64> Ema{TEmaCounterWindowDurations<>{
        TDuration::Minutes(10),
        TDuration::Hours(1),
    }};

    void UpdateEma(TInstant currentTimestamp = TInstant::Now());

    // Adds independent history; repeated calls accumulate it again.
    // Empty history leaves live observations unchanged.
    // History must not be newer than |currentTimestamp|.
    void RestoreHistory(const TEmaCounter<i64>& other, TInstant currentTimestamp = TInstant::Now());
};

static_assert(sizeof(TEmaCounter<i64>) >= 64 - 8, "Consider adding alignment in TPerformanceCountersEma to avoid false sharing.");

////////////////////////////////////////////////////////////////////////////////

struct TChunkReaderPerformanceCounters
    : public TRefCounted
{
    TPerformanceCountersEma StaticChunkRowRead;
    TPerformanceCountersEma StaticChunkRowReadDataWeight;
    TPerformanceCountersEma StaticHunkChunkRowReadDataWeight;
    TPerformanceCountersEma StaticChunkRowLookup;
    TPerformanceCountersEma StaticChunkRowLookupDataWeight;
    TPerformanceCountersEma StaticHunkChunkRowLookupDataWeight;
    TPerformanceCountersEma UserDataBytesTransmitted;
    TPerformanceCountersEma SystemDataBytesTransmitted;

    void IncrementHunkDataWeight(EInitialQueryKind initialQueryKind, i64 value, EWorkloadCategory workloadCategory);
    void Increment(
        const NChunkClient::TClientChunkReadOptions& chunkReadOptions,
        bool isSystemWorkload);
};

DEFINE_REFCOUNTED_TYPE(TChunkReaderPerformanceCounters)

////////////////////////////////////////////////////////////////////////////////

struct TTabletPerformanceCounters
    : public TChunkReaderPerformanceCounters
{
    TPerformanceCountersEma DynamicRowRead;
    TPerformanceCountersEma DynamicRowReadDataWeight;
    TPerformanceCountersEma DynamicRowLookup;
    TPerformanceCountersEma DynamicRowLookupDataWeight;
    TPerformanceCountersEma DynamicRowWrite;
    TPerformanceCountersEma DynamicRowWriteDataWeight;
    TPerformanceCountersEma DynamicRowDelete;
    TPerformanceCountersEma CompactionDataWeight;
    TPerformanceCountersEma PartitioningDataWeight;
    TPerformanceCountersEma LookupError;
    TPerformanceCountersEma WriteError;
    TPerformanceCountersEma LookupCpuTime;
    TPerformanceCountersEma SelectCpuTime;

    bool Initialized = false;
};

DEFINE_REFCOUNTED_TYPE(TTabletPerformanceCounters)

////////////////////////////////////////////////////////////////////////////////

IVersionedReaderPtr CreateVersionedPerformanceCountingReader(
    IVersionedReaderPtr reader,
    TTabletPerformanceCountersPtr performanceCounters,
    EDataSource source,
    EInitialQueryKind initialQueryKind);

ISchemafulUnversionedReaderPtr CreateSchemafulPerformanceCountingReader(
    ISchemafulUnversionedReaderPtr reader,
    TTabletPerformanceCountersPtr performanceCounters,
    EDataSource source,
    EInitialQueryKind initialQueryKind);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTableClient
