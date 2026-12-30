#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/common/traverse.h>

#include <yt/yt/flow/library/cpp/misc/decayed_sum.h>

#include <library/cpp/yt/system/spin_lock.h>

#include <util/generic/function_ref.h>

namespace NYT::NFlow::NWorker {

////////////////////////////////////////////////////////////////////////////////

class TLineageTracker
    : public TRefCounted
{
public:
    void Add(
        const TComputationId& computationId,
        const TComputationSpecPtr& computationSpec,
        const TLineageDelta& delta);
    void Add(
        const TComputationId& computationId,
        const TComputationSpecPtr& computationSpec,
        const TLineageDelta& delta,
        TInstant now);

    TLineageRatios GetRatios(TInstant now);

private:
    struct TCounterState
    {
        TDecayedSum CountCounter{LineageDecayTime};
        TDecayedSum ByteCounter{LineageDecayTime};
        TDecayedSum InputCountCounter{LineageDecayTime};
        TDecayedSum InputByteCounter{LineageDecayTime};
        TInstant LastUpdateTime;
    };

    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    THashMap<TStreamId, THashMap<TStreamId, TCounterState>> Counters_;
    TInstant LastObservationTime_;

    void DoAdd(
        const TComputationId& computationId,
        const TComputationSpecPtr& computationSpec,
        const TLineageDelta& delta,
        TInstant now);
    TLineageRatios DoGetRatios(TInstant now);
};

DEFINE_REFCOUNTED_TYPE(TLineageTracker);

////////////////////////////////////////////////////////////////////////////////

//! Per-job input and attributed output bytes, published only after the epoch commits.
class TBufferIOTracker
    : public TRefCounted
{
public:
    struct TVolumes
    {
        double Input = 0;
        double Output = 0;
    };

    using TInputVolumeMap = THashMap<TStreamId, TVolumes>;
    using TOutputVolumeMap = THashMap<TStreamId, TInputVolumeMap>;

    struct TEdge
    {
        TStreamId Output;
        TStreamId Parent;
        TVolumes Volumes;
    };

    struct TCommitted
    {
        std::optional<TEdge> Edge;
        TLineageDelta Single;
        TOutputVolumeMap Totals;

        void ForEachInput(
            const TStreamId& output,
            TFunctionRef<void(const TStreamId&, TVolumes)> callback) const;
    };

    void Reset(bool enabled);
    void SetPendingDelta(TLineageDelta delta);
    void Commit();
    TCommitted TakeCommitted();

private:
    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    bool Enabled_ = false;
    TLineageDelta Pending_;
    TCommitted Committed_;
};

DEFINE_REFCOUNTED_TYPE(TBufferIOTracker);

////////////////////////////////////////////////////////////////////////////////

IJobLineageTrackerPtr CreateJobLineageTracker(
    TLineageTrackerPtr lineageTracker,
    TComputationId computationId,
    TComputationSpecPtr computationSpec,
    TBufferIOTrackerPtr ioTracker = nullptr);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
