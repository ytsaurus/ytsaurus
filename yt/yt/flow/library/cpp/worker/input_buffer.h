#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/common/public.h>
#include <yt/yt/flow/library/cpp/common/stream_inflight_limits.h>

#include <yt/yt/flow/library/cpp/buffers/public.h>

#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/actions/invoker.h>

#include <yt/yt/library/profiling/sensor.h>

#include <library/cpp/yt/compact_containers/compact_vector.h>

namespace NYT::NFlow::NWorker {

////////////////////////////////////////////////////////////////////////////////

struct TOfferTiming
{
    TDuration RecalculationPeriod;
    TDuration GCTimeout;
};

TOfferTiming MakeOfferTiming(const TDynamicMessageDistributorSpec& spec);
TOfferTiming GetDefaultOfferTiming();

////////////////////////////////////////////////////////////////////////////////

struct IInputBuffer
    : public TRefCounted
{
    using TOnProcessedCallback = TCallback<void(TJobId, std::vector<TMessageId>)>;

    using TConnectionStreamOfferBucket = std::pair<TSystemTimestamp, i64>;    // (MinOrderTimestamp, InflatedByteSize).
    using TConnectionStreamOffer = std::vector<TConnectionStreamOfferBucket>; // Sorted in reversed order.
    using TConnectionOffer = THashMap<TStreamId, TConnectionStreamOffer>;

    using TConnectionLimits = std::vector<TStreamGrant>;
    using TMessageBatches = TCompactVector<std::vector<TInputMessageConstPtr>, 1>;

    struct TTransferRequest
    {
        i64 RequestedBytes = 0;
        i64 HeadBytes = 0;
        i64 HeadId = 0;
        i64 HeadInflatedBytes = 0;
        i64 CarriedBytes = 0;
        i64 CarriedInflatedBytes = 0;
        std::vector<i64> MessageBytes;
    };

    using TTransferRequests = THashMap<TStreamId, TTransferRequest>;

    class TReservation
    {
    public:
        TWeakPtr<IInputBuffer> Buffer;
        THashMap<TStreamId, i64> Bytes;
        bool Oversized = false;
        // A live request context still owns the wire attachment after input admission.
        bool RetainTemporaryBytes = false;
        i64 HeadId = 0;

        TReservation() = default;
        TReservation(const TReservation&) = delete;
        TReservation& operator=(const TReservation&) = delete;
        ~TReservation();

    private:
        friend class TInputBuffer;

        struct TCharge
        {
            TStreamLimitUsageStatePtr State;
            i64 Remaining = 0;
            i64 AcceptedCost = 0;
            int MessageIndex = 0;
        };

        using TCharges = THashMap<TStreamId, TCharge>;
        TCharges Charges_;
        IInvokerPtr Invoker_;
    };

    using TReservationPtr = std::shared_ptr<TReservation>;

    struct TPushResult
    {
        std::vector<EMessageDeliveryState> DeliveryStates;
        TConnectionLimits ConnectionLimits;
        TReservationPtr Reservation;
    };

    //! Applies the new batch settings and ends any delay before the next fetch.
    virtual void Reconfigure(TDynamicComputationSpecPtr dynamicSpec, bool allInputsDrained) = 0;
    virtual void UpdateMessageTransferingInfo(TMessageTransferingInfoPtr messageTransferingInfo) = 0;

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

    //! Applies the offer, admits each batch in order and returns the resulting connection limits.
    //! Calls |onProcessed| when accepted messages are processed.
    virtual TFuture<TPushResult> PushMessages(
        TGuid connectionId,
        TConnectionOffer offer,
        TMessageBatches batches,
        TOnProcessedCallback onProcessed,
        TOfferTiming offerTiming = GetDefaultOfferTiming(),
        TTransferRequests requests = {},
        TReservationPtr reservation = {}) = 0;
};

DEFINE_REFCOUNTED_TYPE(IInputBuffer);

////////////////////////////////////////////////////////////////////////////////

IInputBufferPtr CreateInputBuffer(
    TJobId jobId,
    NFlow::TStreamLimitUsageStateMap streamLimitUsageStates,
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
