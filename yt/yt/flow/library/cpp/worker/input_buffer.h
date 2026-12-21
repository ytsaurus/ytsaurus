#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/common/public.h>
#include <yt/yt/flow/library/cpp/common/stream_inflight_limits.h>

#include <yt/yt/flow/library/cpp/buffers/public.h>

#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/actions/invoker.h>

#include <yt/yt/library/profiling/sensor.h>

namespace NYT::NFlow::NWorker {

////////////////////////////////////////////////////////////////////////////////

struct IInputBuffer
    : public TRefCounted
{
    using TOnProcessedCallback = TCallback<void(TJobId, std::vector<TMessageId>)>;

    using TConnectionStreamOfferBucket = std::pair<TSystemTimestamp, i64>;    // (MinOrderTimestamp, InflatedByteSize).
    using TConnectionStreamOffer = std::vector<TConnectionStreamOfferBucket>; // Sorted in reversed order.
    using TConnectionOffer = THashMap<TStreamId, TConnectionStreamOffer>;

    //! Applies the new batch settings and ends any delay before the next fetch.
    virtual void Reconfigure(TDynamicComputationSpecPtr dynamicSpec, bool allInputsDrained) = 0;
    virtual void UpdateMessageTransferingInfo(TMessageTransferingInfoPtr messageTransferingInfo) = 0;

    // Returns instant result (accepted/declined) and if accepted, calls #onProcessed when message is processed.
    virtual TFuture<std::vector<EMessageDeliveryState>> AddMessages(
        TGuid connectionId,
        std::vector<TInputMessageConstPtr> messages,
        TOnProcessedCallback onProcessed) = 0;

    virtual void AddConnectionOffer(TGuid connectionId, TConnectionOffer offer) = 0;
    virtual TFuture<THashMap<TStreamId, i64>> GetConnectionLimits(TGuid connectionId) = 0;
    // Pass-by-value so the caller can `std::move` ownership in; the implementation moves the
    // deque through Passed() into the SerializedInvoker BIND closure, avoiding a copy.
    virtual void MarkPersisted(std::deque<TMessageId> messageIds) = 0;
    virtual void MarkDeduplicated(std::deque<TMessageId> messageIds) = 0;

    virtual TFuture<THashMap<TStreamId, TInflightMetricsPtr>> GetInflightMetrics() = 0;

    virtual TFuture<std::vector<TInputMessageConstPtr>> GetInputBatch(const THashSet<TStreamId>& allowedStreams) = 0;

    //! Returns the smallest ordering key (stale bit, priority, stabilized timestamp) across the
    //! fronts of the stream queues, or InfinitySystemTimestamp if the buffer is empty.
    //! Reflects the stream priority and the logical time at which the job is currently
    //! lagging — used as a priority key for distributed throttler clients.
    /*!
     *  \note Thread affinity: any
     */
    virtual TSystemTimestamp GetMinOrderingKey() = 0;

    virtual const TComputationId& GetComputationId() = 0;

    //! Whether to attach available source IDs to incoming messages for frontier deduplication.
    /*!
     *  \note Thread affinity: any
     */
    virtual bool NeedsMessageSources() const = 0;
};

DEFINE_REFCOUNTED_TYPE(IInputBuffer);

////////////////////////////////////////////////////////////////////////////////

IInputBufferPtr CreateInputBuffer(
    TJobId jobId,
    NFlow::TStreamLimitUsageStateMap streamLimitUsageStates,
    NFlow::TEpochCycleTrackerPtr epochCycleTracker,
    THashMap<TStreamId, NFlow::TOfferedRateEstimatorPtr> offeredRateEstimators,
    TComputationSpecPtr computationSpec,
    TComputationId computationId,
    TDynamicComputationSpecPtr dynamicSpec,
    IInvokerPtr finalizerPoolInvoker,
    NProfiling::TProfiler profiler,
    std::function<TInstant()> timeProvider = [] {
        return TInstant::Now();
    });

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
