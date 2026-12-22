#pragma once

#include "key_visitor_store.h"
#include "public.h"

#include <yt/yt/flow/library/cpp/computation/job_state/public.h>

#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/public.h>
#include <yt/yt/flow/library/cpp/common/time_provider.h>
#include <yt/yt/flow/library/cpp/common/trigger_condition.h>
#include <yt/yt/flow/library/cpp/common/visit.h>

#include <yt/yt/flow/library/cpp/misc/counter.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/flow/library/cpp/tables/key_states.h>
#include <yt/yt/flow/library/cpp/tables/key_visitor_states.h>
#include <yt/yt/flow/library/cpp/tables/public.h>

#include <yt/yt/client/api/public.h>

#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/profiling/timing.h>

#include <yt/yt/library/profiling/sensor.h>

#include <deque>
#include <functional>
#include <map>
#include <set>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

//! Static, computation-lifetime configuration for a TKeyVisitor instance.
struct TKeyVisitorContext
    : public TRefCounted
{
    TComputationId ComputationId;
    TStreamId StreamId;
    TKeyVisitorStreamSpecPtr Spec;
    TKeyRange PartitionRange;
    TTimerTriggerCondition TimeFilterCondition;
    TJobStateManagerPtr StateManager;
    NTables::IKeyVisitorStatesPtr KeyVisitorStates;
    ITimeProviderPtr TimeProvider;
    IInvokerPtr SerializedInvoker;
    NLogging::TLogger Logger;
    NProfiling::TProfiler Profiler;
    IStatusProfilerPtr StatusProfiler;
};

////////////////////////////////////////////////////////////////////////////////

//! Dynamic configuration delivered through Reconfigure.
struct TDynamicKeyVisitorContext
    : public TRefCounted
{
    TDynamicKeyVisitorStreamSpecPtr DynamicSpec;
    bool Draining = false;
};

////////////////////////////////////////////////////////////////////////////////

//! Per-partition object that visits every key in the computation's internal
//! state space at most once per pass. Coverage is delegated to TKeyVisitorStore;
//! this class owns the throttler, the background fill loop, and the
//! consumer-facing buffer.
class TKeyVisitor
    : public TRefCounted
{
public:
    TKeyVisitor(
        TKeyVisitorContextPtr context,
        TDynamicKeyVisitorContextPtr dynamicContext);

    //! Loads persisted coverage via Store and starts the background fill task.
    //! When |upstreamCompleted|, applies the completion signal after loading coverage
    //! and before background filling starts. Must be called once before GetNextBatch.
    TFuture<void> Init(bool upstreamCompleted = false);

    //! Updates dynamic settings: throttler rate from `period`, background fill
    //! period, draining flag.
    void Reconfigure(TDynamicKeyVisitorContextPtr dynamicContext);

    //! Updates the watermark snapshot used for timestamp filtering.
    void UpdateWatermarkState(TWatermarkStatePtr watermarkState);

    //! Returns up to |batchSize| ready visits drained from the internal
    //! background-filled buffer. Synchronous: never yields the calling fiber.
    //! When draining or out of work yields an empty vector.
    std::vector<TVisit> GetNextBatch(i64 batchSize);

    //! Signals that all upstream non-visit streams are completed; the first pass to
    //! start at or after that moment is Final, after which the visitor reports itself
    //! empty. Idempotent. Ignored by a non-finite stream: such a visitor never
    //! finalizes, and switching a stream back to non-finite drops the signal — though a
    //! pass already marked Final stays final.
    void SetUpstreamCompleted();

    //! Single-entry inflight map; Empty becomes true once the Final pass is
    //! fully committed and the buffer is drained.
    THashMap<TStreamId, TInflightStreamTraverseDataPtr> BuildInflight(TSystemTimestamp now);

    //! Persists the coverage diff produced since the last Sync.
    void Sync(NApi::IDynamicTableTransactionPtr transaction);

    //! Publishes processed-rate accounting after the coverage transaction commits.
    void Commit();

    //! Stops the background fill executor so the owner can drop its last
    //! strong reference. Idempotent.
    void Stop();

private:
    struct TScanSource
    {
        std::function<TFuture<TListStateKeysResult>(i64, const std::optional<TKey>&)> List;
        bool ContributesKeys = true;
        IExternalStateJoinerPtr Joiner;
        //! Last raw key of a full page, or the end of the range when exhausted.
        std::optional<TKey> ReadThrough;
        std::optional<TKey> OffsetExclusive;
    };

    struct TScan
    {
        TKeyRange Range;
        std::optional<TSystemTimestamp> TimestampUpperBound;
        std::vector<TScanSource> Sources;
        //! Matching keys read ahead of the common cursor.
        std::set<TKey> Matches;

        void DiscardListed() const;
    };

    const TKeyVisitorContextPtr Context_;
    TDynamicKeyVisitorContextPtr DynamicContext_;
    const NLogging::TLogger Logger;

    const TKeyVisitorStorePtr Store_;
    //! Holds the most recent background-fill failure (List/seqno).
    const IStatusErrorStatePtr BackgroundFillError_;

    TWatermarkStatePtr WatermarkState_;

    bool UpstreamCompleted_ = false;
    bool FinalPassSynced_{};
    bool FinalPassCommitted_{};

    //! Partial scans indexed by the next pending lower bound in the coverage store.
    std::map<TKey, TScan> Scans_;
    bool ScansInvalidated_ = false;

    // Joiners retain one listed row per key until preload in the current epoch.
    bool HasVisitorDrivenJoiner_ = false;
    std::set<TKey> PendingJoinerKeys_;

    THashSet<TStateName> NonVisitorJoinerWarned_;

    NProfiling::TWallTimer ScanClock_;
    TInstant ScanClockOrigin_;
    TInstant LastBudgetUpdate_;
    long double AvailableHashes_ = 0;
    ui64 DueHashes_{};
    ui64 UnreportedHashes_{};

    //! One chunk of background-prefetched coverage: the sub-range that the
    //! filler MarkScanned'd, plus the visits whose keys still live in it.
    //! As GetNextBatch drains the chunk we either consume the whole entry
    //! (MarkProcessed the full Range and pop) or split it (MarkProcessed
    //! the taken prefix, shift Range.Lower to the first remaining key).
    struct TBufferEntry
    {
        TKeyRange Range;
        std::deque<TVisit> Visits;
    };

    //! FIFO of background-prefetched chunks. Ordered by emission time, not
    //! by key range.
    std::deque<TBufferEntry> Buffer_;
    //! Sum of Visits.size() across all Buffer_ entries — kept here so
    //! BufferRowLimit checks stay O(1).
    i64 BufferRowCount_ = 0;
    // Paired observations of distinct keys and hash coverage, retained across passes.
    TSimpleEmaCounter ScannedKeyRate_;
    TSimpleEmaCounter ScannedHashRate_;

    // Visits whose coverage transaction has committed, not merely prefetched or consumed.
    TSimpleEmaCounter ProcessedRate_;
    i64 PendingProcessedCount_ = 0;
    TSystemTimestamp PendingMinSystemTimestamp_ = InfinitySystemTimestamp;
    TSystemTimestamp PendingMinEventTimestamp_ = InfinitySystemTimestamp;

    const NProfiling::TCounter ScannedBlocksCounter_;
    const NProfiling::TGauge ScanRateLimitGauge_;

    //! Worker-side raw counters surfaced as
    //! /key_visitor_streams/{registered,persisted}_count, mirroring
    //! /input_streams /source_streams /timer_streams. Drive the standard
    //! "processed messages rate" / "generated messages rate" widgets.
    const NProfiling::TCounter RegisteredCounter_;
    const NProfiling::TCounter PersistedCounter_;
    //! Pages through the current pass, throttling and pushing chunks into
    //! Buffer_. One callback per tick; ScheduleOutOfBand drives the
    //! "continue immediately" case.
    NConcurrency::TPeriodicExecutorPtr BackgroundFillExecutor_;

    enum class EIterationOutcome
    {
        //! No work right now — wait for the next periodic invocation.
        Idle,
        //! Hit a read pressure point — re-enter immediately.
        ContinueImmediately,
    };

    void OnUpstreamCompleted(TInstant now);
    void DiscardScans();
    TScan StartScan(TKeyRange range);
    TKey ReadScanPages(TScan* scan, i64 rowBudget);
    void RunBackgroundFillIteration();
    EIterationOutcome DoRunBackgroundFillIteration();
    EIterationOutcome DoRunBackgroundFillIterationGuarded();
    std::optional<double> GetDesiredVisitRate() const;
    double GetCatchupSpeedup() const;
    long double ComputeMaxScanRate() const;
    void RefillScanBudget(TInstant now);
};

DEFINE_REFCOUNTED_TYPE(TKeyVisitor);
DEFINE_REFCOUNTED_TYPE(TKeyVisitorContext);
DEFINE_REFCOUNTED_TYPE(TDynamicKeyVisitorContext);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
