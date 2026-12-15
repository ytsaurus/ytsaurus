#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/tables/key_visitor_states.h>

#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/logging/log.h>
#include <yt/yt/core/ytree/yson_struct.h>

#include <util/generic/function_ref.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

using TKeyVisitorBounds = std::pair<TKey, TKey>;

struct TKeyVisitorRange
    : public NYTree::TYsonStructLite
{
    TKeyVisitorBounds Bounds;
    //! Unix microseconds at the start of the round, independent of subsequent period changes.
    i64 LastVisitedRound{};
    bool Assumed = false;
    bool Finished = false;

    // Prefetched visits are promoted only when consumed. Never serialized.
    std::optional<i64> BufferedRound;

    REGISTER_YSON_STRUCT_LITE(TKeyVisitorRange);

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

//! A contiguous group of ranges persisted at both boundaries.
struct TKeyVisitorBucketState
    : public NYTree::TYsonStructLite
{
    TKeyVisitorBounds Bounds;
    std::vector<TKeyVisitorRange> Ranges;
    double SampledKeys{};
    double SampledHashes{};
    std::optional<TInstant> FinalPassStartedAt;

    REGISTER_YSON_STRUCT_LITE(TKeyVisitorBucketState);

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

class TKeyVisitorStore
    : public TRefCounted
{
public:
    enum class EProgress
    {
        Generated,
        Committed,
    };

    TKeyVisitorStore(
        TComputationId computationId,
        TStreamId streamId,
        TKeyRange partitionRange,
        int bucketCount,
        NTables::IKeyVisitorStatesPtr backend,
        NLogging::TLogger logger);

    TFuture<void> Init(TInstant now, TDuration period);

    std::optional<TKeyRange> GetNextRange(
        TInstant now,
        TDuration period,
        TFunctionRef<bool(const TKeyRange&)> canRead);
    void MarkBuffered(const TKeyRange& range, TInstant now, TDuration period);
    void MarkProcessed(const TKeyRange& range, i64 keyCount);

    ui64 GetDueHashCount(TInstant now, TDuration period) const;
    i64 EstimateDueVisitCount(TSystemTimestamp now, TDuration period, EProgress progress) const;

    bool IsFinalPassComplete() const;
    void OnUpstreamCompleted(TInstant now, TDuration period, bool fullFinalPass, bool hasActiveScans);
    void CancelCompletion();
    bool TryStartFinalPass(TInstant now);

    void Sync(NApi::IDynamicTableTransactionPtr transaction);
    void Commit();

private:
    using TRowMap = THashMap<std::pair<TKey, bool>, NTables::IKeyVisitorStates::TValue>;

    const TComputationId ComputationId_;
    const TStreamId StreamId_;
    const TKeyRange PartitionRange_;
    const int BucketCount_;
    const NTables::IKeyVisitorStatesPtr Backend_;
    const NLogging::TLogger Logger;

    std::vector<TKeyVisitorBucketState> Buckets_;
    std::optional<i64> ClosingRound_;
    bool WaitingForPage_ = false;
    int NextRetryBucketIndex_{};

    std::vector<TKeyVisitorBucketState> Synced_;
    std::vector<TKeyVisitorBucketState> Committed_;
    TRowMap SyncedRows_;
    TRowMap RemoteRows_;

    TKeyVisitorBucketState& GetBucketForPage(const TKeyRange& range);
    void StartFinalPass(TInstant now, std::optional<i64> keepFromRound);
    void SaveBucket(const TKeyVisitorBucketState& bucket);
};

DEFINE_REFCOUNTED_TYPE(TKeyVisitorStore);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
