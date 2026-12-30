#pragma once

#include "input_buffer.h"

#include <yt/yt/flow/library/cpp/buffers/offered_rate_estimator.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/message_batcher.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/misc/counter.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <library/cpp/containers/absl/flat_hash_map.h>

#include <library/cpp/yt/compact_containers/compact_vector.h>

#include <library/cpp/yt/memory/atomic_intrusive_ptr.h>

#include <library/cpp/yt/system/atomic_object.h>

#include <util/generic/ptr.h>
#include <util/random/shuffle.h>

#include <limits>

namespace NYT::NFlow::NWorker {

////////////////////////////////////////////////////////////////////////////////

class TInputBuffer
    : public IInputBuffer
{
public:
    struct TOrderedMessage
    {
        TSystemTimestamp AlignmentTimestamp;
        ui64 SeqNo = 0;
        TInputMessageConstPtr Message;

        bool operator<(const TOrderedMessage& right) const;
    };

    // Min-heap ordered by (AlignmentTimestamp, SeqNo). Keys are inline, so comparisons do not
    // dereference |Message|; pushing a run of messages in key order costs O(1) per element.
    class TMessagesPriorityQueue
    {
    public:
        bool empty() const;
        size_t size() const;
        const TOrderedMessage& front() const;
        void push(TOrderedMessage&& message);
        TOrderedMessage extract_front();

    private:
        std::vector<TOrderedMessage> Heap_;
        size_t HighWatermark_ = 0;
        size_t ExtractionsSinceShrinkCheck_ = 0;
    };

    struct TStreamState;

    struct TMessageState
    {
        // Stream states are allocated once at input creation and outlive all messages.
        TStreamState* Stream = nullptr;
        i64 ByteSize = 0;
        EMessageDeliveryState CurrentDeliveryState;
        TCompactVector<TOnProcessedCallback, 1> Subscribers;
        TInstant RegisterTime;
    };

    struct TTransferDemand
    {
        i64 FreshBytes = 0;
        i64 HeadBytes = 0;
        i64 HeadId = 0;
        i64 HeadInflatedBytes = 0;
        i64 CarriedInflatedBytes = 0;
    };

    struct TConnectionState
    {
        TConnectionStreamOffer Offer;
        bool FreshOffer = false; // First bucket of offer can be accepted even if it is larger than available free space.
        bool HasActivity = false;
        bool WantsTransfers = false;
        bool FirstInOrder = false;
        int IndexInConnection = -1;
        i64 InflatedByteLimit = 0;
        i64 TransferLimit = 0;
        TInstant LastActivityTime;
        TCopyPtr<TTransferDemand> Demand;

        void RecordActivity(TInstant now);
        void Acquire(i64 inflatedSize);
    };

    struct TConnectionStream
    {
        ui32 StreamIndex = 0;
        TConnectionState* State = nullptr;
    };

    using TConnectionIndex = THashMap<TGuid, std::vector<TConnectionStream>>;

    struct TStreamState
    {
        using TConnectionStates = THashMap<TGuid, TConnectionState>;

        ui32 StreamIndex = 0;
        TConnectionStates ConnectionStates;
        i64 RecalculateCounter = 0;
        TInstant LastOfferRoundTime;
        i64 LastRecalculatedLimitBytes = -1;

        TMessagesPriorityQueue Messages;
        i64 ReadyByteSize = 0;
        TStreamOrderingParams OrderingParams;

        TSimpleEmaCounter OfferedMessagesRate{};
        TSimpleEmaCounter OfferedBytesRate{};

        NProfiling::TCounter PersistedMessagesCounter;
        NProfiling::TCounter PersistedBytesCounter;
        TSimpleEmaCounter PersistedMessagesRate{};
        TSimpleEmaCounter PersistedBytesRate{};

        i64 NotPersistedMessageCount = 0;
        i64 NotPersistedByteSize = 0;
        NProfiling::TGauge NotPersistedMessageGauge;

        TStreamUsage Usage;
        bool HasAcceptedMessages = false;

        NFlow::TStreamLimitUsageStatePtr LimitUsageState;
        NFlow::TOfferedRateEstimatorPtr OfferedRateEstimator = New<NFlow::TOfferedRateEstimator>();
    };

public:
    // TODO(gryzlov-ad): Make configuration more granular.
    TInputBuffer(
        TJobId jobId,
        NFlow::TStreamLimitUsageStateMap streamLimitUsageStates,
        THashMap<TStreamId, NFlow::TOfferedRateEstimatorPtr> offeredRateEstimators,
        TComputationSpecPtr computationSpec,
        TComputationId computationId,
        TDynamicComputationSpecPtr dynamicSpec,
        IInvokerPtr finalizerPoolInvoker,
        NProfiling::TProfiler profiler,
        std::function<TInstant()> timeProvider);

    ~TInputBuffer() noexcept override;

    void Reconfigure(TDynamicComputationSpecPtr dynamicSpec, bool allInputsDrained) override;
    void UpdateMessageTransferingInfo(TMessageTransferingInfoPtr messageTransferingInfo) override;

    TFuture<TPushResult> PushMessages(
        TGuid connectionId,
        TConnectionOffer offer,
        TMessageBatches batches,
        TOnProcessedCallback onProcessed,
        TOfferTiming offerTiming = GetDefaultOfferTiming(),
        TTransferRequests requests = {},
        TReservationPtr reservation = {}) override;
    void MarkPersisted(std::deque<TMessageId> messageIds) override;
    void MarkDeduplicated(std::deque<TMessageId> messageIds) override;
    TFuture<THashMap<TStreamId, TInflightMetricsPtr>> GetInflightMetrics() override;

    TFuture<std::vector<TInputMessageConstPtr>> GetInputBatch(const THashSet<TStreamId>& allowedStreams) override;

    TSystemTimestamp GetMinOrderingKey() override;

    static void RecalculateStreamLimits(
        TStreamState& streamState,
        TInstant now,
        TDuration gcTimeout,
        TConnectionIndex* connectionIndex = nullptr,
        TConnectionState* currentOffer = nullptr);

    double ComputeStreamBias(TStreamId streamId, const TInputMessageConstPtr& frontMessage) const;

    const TComputationId& GetComputationId() override;

    bool NeedsMessageSources() const override;

private:
    const TJobId JobId_;
    const TInputOrderingSpecPtr OrderingSpec_;
    const TComputationId ComputationId_;
    const bool NeedsMessageSources_;
    const IInvokerPtr FinalizerPoolInvoker_;
    const IInvokerPtr SerializedInvoker_;

    absl::flat_hash_map<TMessageId, TMessageState, ::THash<TMessageId>> MessageStatesMap_;
    THashMap<TStreamId, TStreamState> StreamStates_;
    std::vector<TStreamState*> NonemptyStreams_;
    // #THashMap rehashes by relinking nodes. Erase the index entry before erasing its node.
    TConnectionIndex ConnectionIndex_;
    ui64 NextSeqNo_ = 0;

    TMessageBatchLimiter BatchLimiter_;
    TDuration BatchDuration_;
    TDuration StaleInputBoostAge_;
    TDuration InputStreamLimitIdleTimeout_;
    TDuration OfferGCTimeout_;
    // Fixed once per key evaluation pass: the merge heap re-evaluates the keys.
    TSystemTimestamp StaleBound_;

    // A consumer fetch. Published by the (single, serial) consumer after the batch-duration delay
    // has already been slept through; completed unconditionally by the scheduled fulfill, or
    // earlier by the message-add path once matching messages appear.
    struct TPendingFetch final
    {
        TPromise<std::vector<TInputMessageConstPtr>> Promise;
        THashSet<TStreamId> AllowedStreams;
    };

    using TPendingFetchPtr = TIntrusivePtr<TPendingFetch>;

    TAtomicIntrusivePtr<TPendingFetch> PendingFetch_;
    // Serialized-invoker-affine budget of items processed by the long insert/persist loops;
    // every FulfillCheckpointPeriod-th item attempts to serve the pending fetch.
    static constexpr i64 FulfillCheckpointPeriod = 1024;
    i64 FulfillCheckpointCounter_ = 0;
    // Instant until which the next fetch must be delayed after a non-full batch.
    std::atomic<TInstant> NotFullBatchDeadline_ = TInstant::Zero();
    TAtomicObject<TPromise<void>> BatchDelayInterrupted_;

    //! Injected clock for status sampling and connection activity. Batch delays use
    //! the wall clock required by #TDelayedExecutor.
    const std::function<TInstant()> TimeProvider_;

    TMessageTransferingInfoPtr MessageTransferingInfo_;

    NProfiling::TEventTimer MessageProcessingTimer_;

    void DoReconfigure(TDynamicComputationSpecPtr dynamicSpec, bool allInputsDrained);
    void DoUpdateMessageTransferingInfo(TMessageTransferingInfoPtr messageTransferingInfo);
    std::vector<EMessageDeliveryState> DoAddMessages(
        TGuid connectionId,
        std::vector<TInputMessageConstPtr> messages,
        const TOnProcessedCallback& onProcessed,
        TInstant now,
        const TTransferRequests& requests,
        TReservation* reservation);
    TReservationPtr ReserveTransfers(
        TGuid connectionId,
        TInstant now,
        TOfferTiming timing,
        TTransferRequests requests,
        TReservation* previous);
    TConnectionState& GetOrCreateConnection(TStreamState* streamState, TGuid connectionId, TInstant now);
    void DoAddConnectionOffer(TGuid connectionId, TConnectionOffer offer, TInstant now, TOfferTiming offerTiming, const TTransferRequests& requests);
    void MaybeRecalculateStreamLimits(TStreamState* stream, TConnectionState& connection, TInstant now, TOfferTiming timing);
    TConnectionLimits DoGetConnectionLimits(TGuid connectionId, TInstant now);
    void DoAcknowledge(
        std::deque<TMessageId> messageIds,
        bool reportProcessed,
        TInstant now);
    THashMap<TStreamId, TInflightMetricsPtr> DoGetInflightMetrics() const;
    TFuture<std::vector<TInputMessageConstPtr>> PublishPendingFetch(THashSet<TStreamId> allowedStreams);
    void FulfillPendingFetch();
    void TryFulfillPendingFetchCheckpoint();
    std::vector<TInputMessageConstPtr> ExtractBatch(const THashSet<TStreamId>& allowedStreams);
    TSystemTimestamp DoGetMinOrderingKey();

    static void ReleaseTransfer(TInputBuffer* buffer, const TStreamId& streamId, const TReservation::TCharge& charge, bool oversized);

    friend class IInputBuffer::TReservation;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
