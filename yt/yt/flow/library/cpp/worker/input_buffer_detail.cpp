#include "input_buffer_detail.h"

#include <yt/yt/flow/library/cpp/buffers/offered_rate_estimator.h>

#include <yt/yt/flow/library/cpp/common/job_directory.h>

#include <yt/yt/flow/library/cpp/misc/prefetch.h>

#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/concurrency/serialized_invoker.h>

namespace NYT::NFlow::NWorker {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

namespace {

constexpr size_t HeapArity = 4;
static_assert(HeapArity >= 2, "HeapArity must be at least 2");

i64 GetTransferWindow(i64 limit)
{
    return limit - limit / 10 - (limit % 10 != 0);
}

// A single 128-bit comparison compiles to branch-free cmp/sbb, unlike the
// short-circuiting (timestamp, seqno) pair comparison.
using TPackedKey = unsigned __int128;

TPackedKey PackOrderedMessageKey(const TInputBuffer::TOrderedMessage& message)
{
    return static_cast<TPackedKey>(message.AlignmentTimestamp.Underlying()) << 64 | message.SeqNo;
}

} // namespace

bool TInputBuffer::TOrderedMessage::operator<(const TOrderedMessage& right) const
{
    return PackOrderedMessageKey(*this) < PackOrderedMessageKey(right);
}

////////////////////////////////////////////////////////////////////////////////

bool TInputBuffer::TMessagesPriorityQueue::empty() const
{
    return Heap_.empty();
}

size_t TInputBuffer::TMessagesPriorityQueue::size() const
{
    return Heap_.size();
}

const TInputBuffer::TOrderedMessage& TInputBuffer::TMessagesPriorityQueue::front() const
{
    YT_ASSERT(!Heap_.empty());
    return Heap_.front();
}

void TInputBuffer::TMessagesPriorityQueue::push(TOrderedMessage&& message)
{
    auto key = PackOrderedMessageKey(message);
    Heap_.push_back(std::move(message));
    HighWatermark_ = std::max(HighWatermark_, Heap_.size());
    size_t index = Heap_.size() - 1;
    if (index == 0 || PackOrderedMessageKey(Heap_[(index - 1) / HeapArity]) <= key) {
        return;
    }
    auto item = std::move(Heap_[index]);
    do {
        size_t parent = (index - 1) / HeapArity;
        Heap_[index] = std::move(Heap_[parent]);
        index = parent;
    } while (index > 0 && key < PackOrderedMessageKey(Heap_[(index - 1) / HeapArity]));
    Heap_[index] = std::move(item);
}

TInputBuffer::TOrderedMessage TInputBuffer::TMessagesPriorityQueue::extract_front()
{
    YT_ASSERT(!Heap_.empty());
    auto result = std::move(Heap_.front());
    auto last = std::move(Heap_.back());
    Heap_.pop_back();

    const size_t size = Heap_.size();
    if (size > 0) {
        const auto lastKey = PackOrderedMessageKey(last);
        size_t index = 0;
        while (true) {
            size_t firstChild = index * HeapArity + 1;
            // |minChild| stays 0 (the root, never a child) when no child beats |last|.
            size_t minChild = 0;
            TPackedKey minKey = lastKey;
            auto considerChild = [&] (size_t child) {
                auto key = PackOrderedMessageKey(Heap_[child]);
                bool less = key < minKey;
                minChild = less ? child : minChild;
                minKey = less ? key : minKey;
            };
            if (Y_LIKELY(firstChild + HeapArity <= size)) {
                for (size_t offset = 0; offset < HeapArity; ++offset) {
                    considerChild(firstChild + offset);
                }
            } else {
                for (size_t child = firstChild; child < size; ++child) {
                    considerChild(child);
                }
            }
            if (minChild == 0) {
                break;
            }
            Heap_[index] = std::move(Heap_[minChild]);
            index = minChild;
        }
        Heap_[index] = std::move(last);
    }

    // A backlog spike must not pin the vector's memory forever. Shrinking right
    // when size drops below capacity/4 would thrash on routine fill/drain cycles,
    // so track the size high watermark instead and reallocate down only when a
    // whole check window (~capacity/4 extractions, which keeps the cost amortized
    // O(1)) passed far below the capacity.
    constexpr size_t minShrinkCapacity = 1024;
    if (4 * ++ExtractionsSinceShrinkCheck_ >= Heap_.capacity() + minShrinkCapacity) {
        if (Heap_.capacity() >= minShrinkCapacity && Heap_.capacity() >= 4 * HighWatermark_) {
            std::vector<TOrderedMessage> shrunk;
            shrunk.reserve(2 * HighWatermark_);
            shrunk.assign(std::make_move_iterator(Heap_.begin()), std::make_move_iterator(Heap_.end()));
            Heap_ = std::move(shrunk);
        }
        HighWatermark_ = Heap_.size();
        ExtractionsSinceShrinkCheck_ = 0;
    }

    return result;
}

////////////////////////////////////////////////////////////////////////////////

void TInputBuffer::TConnectionState::RecordActivity(TInstant now)
{
    HasActivity = true;
    LastActivityTime = std::max(LastActivityTime, now);
}

void TInputBuffer::TConnectionState::Acquire(i64 inflatedSize)
{
    FreshOffer = false;
    InflatedByteLimit -= inflatedSize;
    while (!Offer.empty()) {
        if (Offer.back().second <= inflatedSize) {
            inflatedSize -= Offer.back().second;
            Offer.pop_back();
        } else {
            Offer.back().second -= inflatedSize;
            break;
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

TInputBuffer::TInputBuffer(
    TJobId jobId,
    NFlow::TStreamLimitUsageStateMap streamLimitUsageStates,
    THashMap<TStreamId, NFlow::TOfferedRateEstimatorPtr> offeredRateEstimators,
    TComputationSpecPtr computationSpec,
    TComputationId computationId,
    TDynamicComputationSpecPtr dynamicSpec,
    IInvokerPtr finalizerPoolInvoker,
    NProfiling::TProfiler profiler,
    std::function<TInstant()> timeProvider)
    : JobId_(jobId)
    , OrderingSpec_(computationSpec->InputOrdering)
    , ComputationId_(std::move(computationId))
    , NeedsMessageSources_(computationSpec->InputDeduplication != EInputDeduplication::InputMessages)
    , FinalizerPoolInvoker_(finalizerPoolInvoker)
    , SerializedInvoker_(CreateSerializedInvoker(finalizerPoolInvoker, "InputBuffer"))
    , BatchLimiter_(dynamicSpec->MaxRowsPerBatch, dynamicSpec->MaxBytesPerBatch, dynamicSpec->MaxKeysPerBatch)
    , BatchDuration_(dynamicSpec->BatchDuration)
    , StaleInputBoostAge_(dynamicSpec->StaleInputBoostAge)
    , InputStreamLimitIdleTimeout_(dynamicSpec->InputStreamLimitIdleTimeout)
    , TimeProvider_(std::move(timeProvider))
    , MessageTransferingInfo_(New<TMessageTransferingInfo>())
    , MessageProcessingTimer_(profiler.Timer("/message_processing_time"))
{
    const auto inputStreamOrder = BuildInputStreamOrder(computationSpec->InputStreamIds);
    const auto now = TimeProvider_();
    for (const auto& streamId : computationSpec->InputStreamIds) {
        auto streamProfiler = profiler
            .WithPrefix("/input_streams")
            .WithTag("stream_id", streamId.Underlying());
        auto& streamState = StreamStates_[streamId];
        streamState.StreamIndex = *FindInputStreamIndex(inputStreamOrder, streamId);
        streamState.OrderingParams.Priority = GetOrDefault(OrderingSpec_->StreamPriorities, streamId);
        streamState.OfferedMessagesRate.Update(0, now);
        streamState.OfferedBytesRate.Update(0, now);
        streamState.PersistedMessagesRate.Update(0, now);
        streamState.PersistedBytesRate.Update(0, now);
        streamState.PersistedMessagesCounter = streamProfiler.Counter("/persisted_count");
        streamState.PersistedBytesCounter = streamProfiler.Counter("/persisted_bytes");
        streamState.NotPersistedMessageGauge = streamProfiler.Gauge("/input_buffer_not_persisted_message_count");
        auto it = streamLimitUsageStates.find(streamId);
        YT_VERIFY(it != streamLimitUsageStates.end());
        streamState.LimitUsageState = std::move(it->second);
        if (auto estimatorIt = offeredRateEstimators.find(streamId);
            estimatorIt != offeredRateEstimators.end() && estimatorIt->second)
        {
            streamState.OfferedRateEstimator = std::move(estimatorIt->second);
        }
    }
}

TInputBuffer::~TInputBuffer() noexcept
{
    FinalizerPoolInvoker_->Invoke(BIND([
        messageStates = std::move(MessageStatesMap_),
        streamStates = std::move(StreamStates_),
        connectionIndex = std::move(ConnectionIndex_)
    ] () mutable {
        connectionIndex.clear();
        messageStates.clear();
        streamStates.clear();
    }));
}

void TInputBuffer::Reconfigure(TDynamicComputationSpecPtr dynamicSpec, bool allInputsDrained)
{
    SerializedInvoker_->Invoke(
        BIND(&TInputBuffer::DoReconfigure, MakeStrong(this), std::move(dynamicSpec), allInputsDrained));
}

void TInputBuffer::DoReconfigure(TDynamicComputationSpecPtr dynamicSpec, bool allInputsDrained)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(SerializedInvoker_);
    BatchLimiter_ = TMessageBatchLimiter(
        dynamicSpec->MaxRowsPerBatch,
        dynamicSpec->MaxBytesPerBatch,
        dynamicSpec->MaxKeysPerBatch);
    BatchDuration_ = dynamicSpec->BatchDuration;
    if (dynamicSpec->Draining && allInputsDrained && dynamicSpec->DrainedBatchPeriod) {
        BatchDuration_ = std::min(BatchDuration_, *dynamicSpec->DrainedBatchPeriod);
    }
    StaleInputBoostAge_ = dynamicSpec->StaleInputBoostAge;
    InputStreamLimitIdleTimeout_ = dynamicSpec->InputStreamLimitIdleTimeout;

    NotFullBatchDeadline_.store(TInstant::Zero());
    if (auto interrupted = BatchDelayInterrupted_.Exchange(TPromise<void>())) {
        interrupted.TrySet();
    }
}

void TInputBuffer::UpdateMessageTransferingInfo(TMessageTransferingInfoPtr messageTransferingInfo)
{
    YT_VERIFY(messageTransferingInfo);

    SerializedInvoker_->Invoke(
        BIND(&TInputBuffer::DoUpdateMessageTransferingInfo, MakeStrong(this), std::move(messageTransferingInfo)));
}

void TInputBuffer::DoUpdateMessageTransferingInfo(TMessageTransferingInfoPtr messageTransferingInfo)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(SerializedInvoker_);
    MessageTransferingInfo_ = std::move(messageTransferingInfo);
}

std::vector<EMessageDeliveryState> TInputBuffer::DoAddMessages(
    TGuid connectionId,
    std::vector<TInputMessageConstPtr> messages,
    const TOnProcessedCallback& onProcessed,
    TInstant now,
    const TTransferRequests& requests,
    TReservation* reservation)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(SerializedInvoker_);
    std::vector<EMessageDeliveryState> deliveryStates;
    deliveryStates.reserve(messages.size());
    THashSet<TStreamId> congestionDeclinedStreams;

    struct TAcceptedStreamCounters
    {
        i64 InflatedBytes = 0;
        i64 MaxAlignmentTimestamp = 0;
        i64 OfferedCount = 0;
        i64 OfferedBytes = 0;
    };

    THashMap<TStreamState*, TAcceptedStreamCounters> acceptedByStream;
    const TStreamId* chargedStream = nullptr;
    TReservation::TCharge* charge = nullptr;
    const TTransferRequest* request = nullptr;

    MakePrefetcher()
        .Add([] (const TInputMessageConstPtr& message) {
            Y_PREFETCH_READ(message.Get(), 3);
        })
        .Add([] (const TInputMessageConstPtr& message) {
            message->MessageId.Prefetch();
        })
        .Add([this] (const TInputMessageConstPtr& message) {
            MessageStatesMap_.prefetch(message->MessageId);
        })
        .ForEach(messages, [&] (TInputMessageConstPtr& message) {
            TryFulfillPendingFetchCheckpoint();
            i64 transferBytes = 0;
            if (reservation) {
                if (!chargedStream || *chargedStream != message->StreamId) {
                    const auto it = reservation->Charges_.find(message->StreamId);

                    THROW_ERROR_EXCEPTION_UNLESS(it != reservation->Charges_.end(), "Unreserved input stream");

                    chargedStream = &it->first;
                    charge = &it->second;
                    request = requests.FindPtr(*chargedStream);
                }

                THROW_ERROR_EXCEPTION_UNLESS(request && charge->MessageIndex < std::ssize(request->MessageBytes),
                    "Missing input transfer charge");

                transferBytes = request->MessageBytes[charge->MessageIndex++];
            }
            auto messageStateIt = MessageStatesMap_.find(message->MessageId);
            if (messageStateIt != MessageStatesMap_.end()) {
                deliveryStates.push_back(messageStateIt->second.CurrentDeliveryState);
                messageStateIt->second.Subscribers.push_back(onProcessed);
                return;
            }

            if (congestionDeclinedStreams.contains(message->StreamId)) {
                deliveryStates.push_back(EMessageDeliveryState::CongestionDeclined);
                return;
            }

            auto& streamState = GetOrCrash(StreamStates_, message->StreamId);
            auto& streamConnectionState = GetOrCreateConnection(&streamState, connectionId, now);

            // Pre-accept check: a stream with room admits one message even if it alone exceeds the limit.
            const auto& limits = streamState.LimitUsageState;
            const auto used = streamState.Usage.GetInflatedInflightBytes(limits->GetInflationPerMessage());
            const auto limit = limits->GetLimitBytes();
            const auto reserved = streamState.Usage.ReservedBytes;
            if (used > limit || (!charge && reserved > 0 && reserved >= limit - used)) {
                congestionDeclinedStreams.insert(message->StreamId);
                deliveryStates.push_back(EMessageDeliveryState::CongestionDeclined);
                return;
            }

            streamConnectionState.RecordActivity(now);
            streamConnectionState.Acquire(InflatedByteSize(message->ByteSize));
            if (charge) {
                const i64 inflated = InflatedByteSize(message->ByteSize);
                THROW_ERROR_EXCEPTION_UNLESS(transferBytes >= inflated && charge->Remaining >= inflated,
                    "Insufficient input transfer reservation");
                if (charge->AcceptedCost == 0) {
                    charge->AcceptedCost = used;
                }
                charge->AcceptedCost = std::min(limit, charge->AcceptedCost + transferBytes);
                // A checkpoint can publish the usage before this batch finishes.
                charge->Remaining -= inflated;
                streamState.Usage.ReservedBytes -= inflated;
            }
            streamState.Usage.CumulativeByteIn += message->ByteSize;
            ++streamState.Usage.CumulativeCountIn;

            auto& accepted = acceptedByStream[&streamState];
            accepted.InflatedBytes += InflatedByteSize(message->ByteSize);
            accepted.MaxAlignmentTimestamp = std::max<i64>(
                accepted.MaxAlignmentTimestamp,
                message->AlignmentTimestamp.Underlying());

            auto [it, inserted] = MessageStatesMap_.try_emplace(message->MessageId);

            YT_VERIFY(inserted);

            auto& messageState = it->second;
            messageState.Stream = &streamState;
            messageState.ByteSize = message->ByteSize;
            messageState.CurrentDeliveryState = EMessageDeliveryState::Accepted;
            messageState.Subscribers.push_back(onProcessed);
            messageState.RegisterTime = now;

            if (streamState.Messages.empty()) {
                NonemptyStreams_.push_back(&streamState);
            }

            streamState.Messages.push(TOrderedMessage{
                .AlignmentTimestamp = message->AlignmentTimestamp,
                .SeqNo = NextSeqNo_++,
                .Message = std::move(message),
            });
            ++accepted.OfferedCount;
            accepted.OfferedBytes += messageState.ByteSize;
            streamState.ReadyByteSize += messageState.ByteSize;

            ++streamState.NotPersistedMessageCount;
            streamState.NotPersistedByteSize += messageState.ByteSize;
            streamState.NotPersistedMessageGauge.Update(streamState.NotPersistedMessageCount);

            deliveryStates.push_back(EMessageDeliveryState::Accepted);
        });

    YT_VERIFY(deliveryStates.size() == messages.size());

    for (const auto& [streamState, accepted] : acceptedByStream) {
        streamState->HasAcceptedMessages = true;
        streamState->OfferedRateEstimator->RecordAccepted(
            accepted.InflatedBytes,
            accepted.MaxAlignmentTimestamp);
        streamState->OfferedMessagesRate.Inc(accepted.OfferedCount, now);
        streamState->OfferedBytesRate.Inc(accepted.OfferedBytes, now);
    }

    FulfillPendingFetch();

    for (auto* streamState : NonemptyStreams_) {
        if (!streamState->HasAcceptedMessages) {
            streamState->LimitUsageState->RepublishIfPeakReset(streamState->Usage);
        }
    }

    for (const auto& [streamState, _] : acceptedByStream) {
        streamState->HasAcceptedMessages = false;
        streamState->LimitUsageState->Update(streamState->Usage);
    }

    return deliveryStates;
}

TFuture<IInputBuffer::TPushResult> TInputBuffer::PushMessages(
    TGuid connectionId,
    TConnectionOffer offer,
    TMessageBatches batches,
    TOnProcessedCallback onProcessed,
    TOfferTiming offerTiming,
    TTransferRequests requests,
    TReservationPtr reservation)
{
    return BIND([
        this_ = MakeStrong(this),
        connectionId,
        offer = std::move(offer),
        batches = std::move(batches),
        onProcessed = std::move(onProcessed),
        offerTiming,
        requests = std::move(requests),
        reservation = std::move(reservation),
        now = TimeProvider_()
    ] () mutable {
        if (reservation) {
            THROW_ERROR_EXCEPTION_UNLESS(reservation->Buffer.Lock().Get() == this_.Get() && !reservation->Charges_.empty(),
                "Input transfer reservation belongs to a different or stopped input buffer");
            for (const auto& [_, charge] : reservation->Charges_) {
                auto guard = Guard(charge.State->Transfer.Lock);
                const bool closed = charge.State->Transfer.Closed;
                guard.Release();
                THROW_ERROR_EXCEPTION_IF(closed, "Input transfer reservation belongs to a removed job");
            }
        }
        this_->DoAddConnectionOffer(connectionId, std::move(offer), now, offerTiming, requests);

        TPushResult result;
        // Keep congestion decisions and rate samples separate and try to fulfill a pending fetch after each record.
        for (auto& batch : batches) {
            auto states = this_->DoAddMessages(connectionId, std::move(batch), onProcessed, now, requests, reservation.get());
            if (result.DeliveryStates.empty()) {
                result.DeliveryStates = std::move(states);
            } else {
                result.DeliveryStates.insert(result.DeliveryStates.end(), states.begin(), states.end());
            }
        }

        if (reservation || !requests.empty()) {
            result.Reservation = this_->ReserveTransfers(connectionId, now, offerTiming, std::move(requests), reservation.get());
        }
        result.ConnectionLimits = this_->DoGetConnectionLimits(connectionId, now);
        return result;
    })
        .AsyncVia(SerializedInvoker_)
        .Run();
}

IInputBuffer::TReservation::~TReservation()
{
    if (!Charges_.empty()) {
        Invoker_->Invoke(BIND([weak = Buffer, charges = std::move(Charges_), oversized = Oversized] {
            auto buffer = weak.Lock();
            for (const auto& [streamId, charge] : charges) {
                TInputBuffer::ReleaseTransfer(dynamic_cast<TInputBuffer*>(buffer.Get()), streamId, charge, oversized);
            }
        }));
    }
}

void TInputBuffer::ReleaseTransfer(TInputBuffer* buffer, const TStreamId& streamId, const TReservation::TCharge& charge, bool oversized)
{
    // A stopped job leaves only its accounting slot and invoker behind.
    auto* stream = buffer ? buffer->StreamStates_.FindPtr(streamId) : nullptr;
    TStreamUsage detached;
    if (!stream) {
        detached = charge.State->Read();
    }
    auto& usage = stream ? stream->Usage : detached;
    YT_VERIFY(usage.ReservedBytes >= charge.Remaining);
    usage.ReservedBytes -= charge.Remaining;
    charge.State->Update(usage, charge.AcceptedCost);
    if (oversized) {
        auto guard = Guard(charge.State->Transfer.Lock);
        charge.State->Transfer.InUse = false;
    }
}

void TInputBuffer::MaybeRecalculateStreamLimits(TStreamState* stream, TConnectionState& connection, TInstant now, TOfferTiming timing)
{
    // A limit change needs an immediate regrant, but must not postpone the next offer round.
    const bool offerRoundElapsed = --stream->RecalculateCounter <= 0 ||
        now - stream->LastOfferRoundTime >= timing.RecalculationPeriod;
    if (offerRoundElapsed || stream->LimitUsageState->GetLimitBytes() != stream->LastRecalculatedLimitBytes) {
        RecalculateStreamLimits(*stream, now, timing.GCTimeout, &ConnectionIndex_, connection.Offer.empty() ? nullptr : &connection);
        if (offerRoundElapsed) {
            stream->LastOfferRoundTime = std::max(stream->LastOfferRoundTime, now);
            stream->RecalculateCounter = std::ssize(stream->ConnectionStates);
        }
        stream->LimitUsageState->Update(stream->Usage);
    }
}

IInputBuffer::TReservationPtr TInputBuffer::ReserveTransfers(
    TGuid connectionId,
    TInstant now,
    TOfferTiming timing,
    TTransferRequests requests,
    TReservation* previous)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(SerializedInvoker_);

    auto result = std::make_shared<TReservation>();
    result->Buffer = MakeWeak(static_cast<IInputBuffer*>(this));
    result->Invoker_ = SerializedInvoker_;
    if (previous) {
        for (auto& [streamId, charge] : previous->Charges_) {
            auto* request = requests.FindPtr(streamId);
            const auto carry = request ? request->CarriedBytes : 0;
            THROW_ERROR_EXCEPTION_UNLESS(carry >= 0 && carry <= charge.Remaining && (!previous->Oversized || carry == 0),
                "Invalid carried input transfer reservation");
        }
        for (auto& [streamId, charge] : previous->Charges_) {
            auto* request = requests.FindPtr(streamId);
            if (request && request->CarriedBytes > 0) {
                charge.Remaining -= request->CarriedBytes;
                result->Bytes[streamId] = request->CarriedBytes;
                result->Charges_[streamId] = {charge.State, request->CarriedBytes};
            }
            if (!previous->RetainTemporaryBytes) {
                ReleaseTransfer(this, streamId, charge, previous->Oversized);
            }
        }
        if (!previous->RetainTemporaryBytes) {
            previous->Charges_.clear();
        }
    }

    const bool carrying = !result->Bytes.empty();
    for (const auto& [streamId, request] : requests) {
        auto* stream = StreamStates_.FindPtr(streamId);
        if (!stream) {
            continue;
        }
        auto& current = GetOrCreateConnection(stream, connectionId, now);
        if (!current.Demand) {
            current.Demand.Reset(new TTransferDemand);
        }
        current.WantsTransfers = true;
        *current.Demand = {
            .FreshBytes = request.RequestedBytes - request.CarriedBytes,
            .HeadBytes = request.HeadBytes,
            .HeadId = request.HeadId,
            .HeadInflatedBytes = request.HeadInflatedBytes,
            .CarriedInflatedBytes = request.CarriedInflatedBytes,
        };
        MaybeRecalculateStreamLimits(stream, current, now, timing);
        auto* connection = stream->ConnectionStates.FindPtr(connectionId);
        const auto& state = stream->LimitUsageState;
        if (!connection) {
            continue;
        }

        const auto& demand = *connection->Demand;
        const auto used = stream->Usage.GetInflatedInflightBytes(state->GetInflationPerMessage());
        auto& transfer = state->Transfer;
        auto guard = Guard(transfer.Lock);
        if (transfer.Closed) {
            continue;
        }
        const auto limit = state->GetLimitBytes();
        const auto free = GetTransferWindow(limit) - used - stream->Usage.ReservedBytes;
        const bool eligible = demand.HeadBytes > 0 && connection->InflatedByteLimit >= demand.CarriedInflatedBytes &&
            connection->InflatedByteLimit - demand.CarriedInflatedBytes >= demand.HeadInflatedBytes;
        i64 bytes = std::min({connection->TransferLimit, free, demand.FreshBytes});
        const bool waiting = eligible && connection->FirstInOrder && limit > 0 && !used && !stream->Usage.ReservedBytes &&
            demand.HeadBytes > free;
        if (transfer.ConnectionId == connectionId || connection->FirstInOrder) {
            if (!waiting || transfer.ConnectionId != connectionId ||
                transfer.HeadId != demand.HeadId || transfer.HeadBytes != demand.HeadBytes)
            {
                transfer.AssignedUntil = {};
                transfer.WaitingSince = now;
                transfer.ConnectionId = connectionId;
                transfer.HeadId = demand.HeadId;
                transfer.HeadBytes = waiting ? demand.HeadBytes : 0;
            }
            transfer.ValidUntil = now + timing.GCTimeout;
            transfer.PollPeriod = timing.RecalculationPeriod;
        }

        if (waiting && !carrying && !result->Oversized && (!transfer.Managed || now < transfer.AssignedUntil)) {
            result->Oversized = true;
            result->HeadId = demand.HeadId;
            transfer.InUse = true;
            transfer.HeadBytes = 0;
            transfer.AssignedUntil = {};
            bytes = demand.HeadBytes;
        } else if (result->Oversized || !eligible || bytes < demand.HeadBytes) {
            continue;
        }
        stream->Usage.ReservedBytes += bytes;
        state->Update(stream->Usage);
        guard.Release();
        if (result->Oversized) {
            for (const auto& [otherId, charge] : result->Charges_) {
                ReleaseTransfer(this, otherId, charge, /*oversized*/ false);
            }
            result->Charges_.clear();
            result->Bytes.clear();
        }
        connection->TransferLimit = 0;
        connection->FirstInOrder = false;
        result->Bytes[streamId] += bytes;
        result->Charges_[streamId] = {state, result->Bytes[streamId]};
    }
    return result->Bytes.empty() ? nullptr : result;
}

TInputBuffer::TConnectionState& TInputBuffer::GetOrCreateConnection(
    TStreamState* streamState,
    TGuid connectionId,
    TInstant now)
{
    auto [it, inserted] = streamState->ConnectionStates.try_emplace(connectionId);
    auto& state = it->second;
    if (inserted) {
        state.LastActivityTime = now;
        auto& streams = ConnectionIndex_[connectionId];
        state.IndexInConnection = std::ssize(streams);
        streams.push_back({streamState->StreamIndex, &state});
    }

    return state;
}

void TInputBuffer::DoAddConnectionOffer(
    TGuid connectionId,
    TConnectionOffer offer,
    TInstant now,
    TOfferTiming offerTiming,
    const TTransferRequests& requests)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(SerializedInvoker_);

    // Extraction uses the timeout from the latest push to this buffer.
    OfferGCTimeout_ = offerTiming.GCTimeout;
    for (auto& [streamId, streamOffer] : offer) {
        auto streamStateIt = StreamStates_.find(streamId);
        if (streamStateIt == StreamStates_.end()) {
            continue;
        }

        auto& streamState = streamStateIt->second;
        auto& connectionState = GetOrCreateConnection(&streamState, connectionId, now);
        connectionState.Offer = std::move(streamOffer);
        const auto* request = requests.FindPtr(streamId);
        const auto previousHeadId = connectionState.Demand ? connectionState.Demand->HeadId : 0;
        connectionState.FirstInOrder &= request && previousHeadId == request->HeadId;
        connectionState.WantsTransfers = request != nullptr;
        connectionState.FreshOffer = true;
        if (!connectionState.Offer.empty()) {
            connectionState.RecordActivity(now);
        }

        // A transfer needs the actual remainder of the offer after admitting this group.
        if (!connectionState.WantsTransfers) {
            connectionState.Demand.Reset();
            MaybeRecalculateStreamLimits(&streamState, connectionState, now, offerTiming);
        } else if (connectionState.Demand) {
            *connectionState.Demand = {};
        }
    }
}

IInputBuffer::TConnectionLimits TInputBuffer::DoGetConnectionLimits(TGuid connectionId, TInstant now)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(SerializedInvoker_);
    TConnectionLimits result;
    if (auto it = ConnectionIndex_.find(connectionId); it != ConnectionIndex_.end()) {
        result.reserve(it->second.size());
        for (const auto& [streamIndex, state] : it->second) {
            if (state->InflatedByteLimit > 0 &&
                (!InputStreamLimitIdleTimeout_ ||
                    (state->HasActivity && now - state->LastActivityTime < InputStreamLimitIdleTimeout_)))
            {
                result.emplace_back(streamIndex, state->InflatedByteLimit);
            }
        }
    }

    return result;
}

void TInputBuffer::MarkPersisted(std::deque<TMessageId> messageIds)
{
    auto now = TimeProvider_();
    SerializedInvoker_->Invoke(
        BIND(
            &TInputBuffer::DoAcknowledge,
            MakeStrong(this),
            Passed(std::move(messageIds)),
            /*reportProcessed*/ true,
            now));
}

void TInputBuffer::MarkDeduplicated(std::deque<TMessageId> messageIds)
{
    auto now = TimeProvider_();
    SerializedInvoker_->Invoke(
        BIND(
            &TInputBuffer::DoAcknowledge,
            MakeStrong(this),
            Passed(std::move(messageIds)),
            /*reportProcessed*/ false,
            now));
}

namespace {

struct TOnProcessedCallbackHash
{
    size_t operator()(const IInputBuffer::TOnProcessedCallback& callback) const
    {
        return THash<void*>()(callback.GetHandle());
    }
};

} // namespace

void TInputBuffer::DoAcknowledge(
    std::deque<TMessageId> messageIds,
    bool reportProcessed,
    TInstant now)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(SerializedInvoker_);
    absl::flat_hash_map<
        TOnProcessedCallback,
        std::vector<TMessageId>,
        TOnProcessedCallbackHash>
        messageIdsByCallback;

    struct TProcessedStreamCounters
    {
        i64 Count = 0;
        i64 Bytes = 0;
    };

    THashMap<TStreamState*, TProcessedStreamCounters> processedByStream;

    MakePrefetcher()
        .Add([] (const TMessageId& messageId) {
            messageId.Prefetch();
        })
        .Add([this] (const TMessageId& messageId) {
            MessageStatesMap_.prefetch(messageId);
        })
        .ForEach(messageIds, [&] (const TMessageId& messageId) {
            TryFulfillPendingFetchCheckpoint();
            auto it = GetIteratorOrCrash(MessageStatesMap_, messageId);
            auto& messageState = it->second;

            for (auto& callback : messageState.Subscribers) {
                messageIdsByCallback.try_emplace(std::move(callback)).first->second.push_back(messageId);
            }
            auto& streamState = *messageState.Stream;
            if (reportProcessed) {
                MessageProcessingTimer_.Record(now - messageState.RegisterTime);
                auto& counters = processedByStream[messageState.Stream];
                ++counters.Count;
                counters.Bytes += messageState.ByteSize;
            }

            --streamState.NotPersistedMessageCount;
            streamState.NotPersistedByteSize -= messageState.ByteSize;
            streamState.NotPersistedMessageGauge.Update(streamState.NotPersistedMessageCount);

            MessageStatesMap_.erase(it);
        });

    // EMA counters accept only one cumulative update per timestamp.
    for (const auto& [stream, counters] : processedByStream) {
        stream->PersistedMessagesCounter.Increment(counters.Count);
        stream->PersistedBytesCounter.Increment(counters.Bytes);
        stream->PersistedMessagesRate.Inc(counters.Count, now);
        stream->PersistedBytesRate.Inc(counters.Bytes, now);
    }

    FinalizerPoolInvoker_->Invoke(BIND([jobId = JobId_, messageIdsByCallback = std::move(messageIdsByCallback)] () mutable {
        for (auto& [callback, callbackMessageIds] : messageIdsByCallback) {
            callback(jobId, std::move(callbackMessageIds));
        }
    }));
}

TFuture<THashMap<TStreamId, TInflightMetricsPtr>> TInputBuffer::GetInflightMetrics()
{
    return BIND(&TInputBuffer::DoGetInflightMetrics, MakeStrong(this))
        .AsyncVia(SerializedInvoker_)
        .Run();
}

THashMap<TStreamId, TInflightMetricsPtr> TInputBuffer::DoGetInflightMetrics() const
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(SerializedInvoker_);

    const auto now = TimeProvider_();
    THashMap<TStreamId, TInflightMetricsPtr> result;
    for (const auto& [streamId, streamState] : StreamStates_) {
        auto metrics = New<TInflightMetrics>();
        metrics->Count = streamState.NotPersistedMessageCount;
        metrics->ByteSize = streamState.NotPersistedByteSize;
        metrics->ReadyCount = std::ssize(streamState.Messages);
        metrics->ReadyByteSize = streamState.ReadyByteSize;
        metrics->OfferedCountPerSec = streamState.OfferedMessagesRate.GetDecayedRate(now);
        metrics->OfferedBytesPerSec = streamState.OfferedBytesRate.GetDecayedRate(now);

        metrics->ProcessedCountPerSec = streamState.PersistedMessagesRate.GetDecayedRate(now);
        metrics->ProcessedBytesPerSec = streamState.PersistedBytesRate.GetDecayedRate(now);
        result.emplace(streamId, std::move(metrics));
    }
    return result;
}

double TInputBuffer::ComputeStreamBias(TStreamId streamId, const TInputMessageConstPtr& frontMessage) const
{
    auto statistics = GetOrDefault(MessageTransferingInfo_->StreamTimestampStatistics, streamId);
    if (statistics.MessageCount == 0) {
        statistics.RegisterMessage(TTimestampStatistics::ComputeRegistrationInfo(*frontMessage));
    }
    return ComputeOrderingTimestampBias(streamId, statistics, OrderingSpec_);
}

TFuture<std::vector<TInputMessageConstPtr>> TInputBuffer::GetInputBatch(const THashSet<TStreamId>& allowedStreams)
{
    auto now = TInstant::Now();
    auto deadline = NotFullBatchDeadline_.load();
    if (now < deadline) {
        auto interrupted = NewPromise<void>();
        BatchDelayInterrupted_.Store(interrupted);
        // Reconfiguration may have cleared the deadline before we registered the waiter.
        if (NotFullBatchDeadline_.load() == deadline) {
            return AnySet<void>({interrupted.ToFuture(), TDelayedExecutor::MakeDelayed(deadline - now)})
                .Apply(BIND(&TInputBuffer::PublishPendingFetch, MakeStrong(this), allowedStreams));
        }
    }
    return PublishPendingFetch(allowedStreams);
}

TFuture<std::vector<TInputMessageConstPtr>> TInputBuffer::PublishPendingFetch(THashSet<TStreamId> allowedStreams)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto pendingFetch = New<TPendingFetch>();
    pendingFetch->Promise = NewPromise<std::vector<TInputMessageConstPtr>>();
    pendingFetch->AllowedStreams = std::move(allowedStreams);
    auto future = pendingFetch->Promise.ToFuture();

    auto previous = PendingFetch_.Exchange(pendingFetch);
    YT_VERIFY(!previous);

    SerializedInvoker_->Invoke(BIND(&TInputBuffer::FulfillPendingFetch, MakeStrong(this)));

    return future;
}

void TInputBuffer::FulfillPendingFetch()
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(SerializedInvoker_);

    auto pendingFetch = PendingFetch_.Exchange(TPendingFetchPtr());
    if (!pendingFetch) {
        // The add path has already served it.
        return;
    }
    pendingFetch->Promise.Set(ExtractBatch(pendingFetch->AllowedStreams));
}

void TInputBuffer::TryFulfillPendingFetchCheckpoint()
{
    // Deliberately no affinity assert before the counter: this is called per message on the
    // hot insert/persist loops and must stay branch-cheap.
    if ((FulfillCheckpointCounter_++ % FulfillCheckpointPeriod) != 0) {
        return;
    }
    FulfillPendingFetch();
}

std::vector<TInputMessageConstPtr> TInputBuffer::ExtractBatch(const THashSet<TStreamId>& allowedStreams)
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(SerializedInvoker_);

    using TPriority = std::pair<TSystemTimestamp, ui64>;
    std::vector<std::pair<TMessagesPriorityQueue*, std::function<TPriority()>>> queues;
    std::vector<TStreamState*> extractionStreamStates;
    size_t queuedMessageCount = 0;

    const auto now = TimeProvider_();
    StaleBound_ = GetStaleInputBoostBound(now, StaleInputBoostAge_);
    for (auto& [streamId, streamState] : StreamStates_) {
        if (!streamState.Messages.empty() && allowedStreams.contains(streamId)) {
            streamState.OrderingParams.Bias = ComputeStreamBias(streamId, streamState.Messages.front().Message);
            queues.emplace_back(&streamState.Messages, [this, state = &streamState] () -> TPriority {
                YT_ASSERT(!state->Messages.empty());

                const auto& front = state->Messages.front();
                return {
                    MakeOrderingKey(front.AlignmentTimestamp, front.Message->SystemTimestamp, state->OrderingParams, StaleBound_),
                    front.SeqNo,
                };
            });
            extractionStreamStates.push_back(&streamState);
            queuedMessageCount += streamState.Messages.size();
        }
    }

    auto batchLimiter = BatchLimiter_;
    std::vector<TInputMessageConstPtr> batch;
    const size_t estimatedBatchMessageCount = std::min<size_t>(queuedMessageCount, batchLimiter.GetMaxRowsPerBatch());
    batch.reserve(estimatedBatchMessageCount);

    MergingExtractBatch(
        std::move(queues),
        [] (TOrderedMessage& message) -> TInputMessageConstPtr& {
            return message.Message;
        },
        batchLimiter,
        [&] (TOrderedMessage& orderedMessage) {
            auto& streamState = GetOrCrash(StreamStates_, orderedMessage.Message->StreamId);
            streamState.Usage.CumulativeByteOut += orderedMessage.Message->ByteSize;
            ++streamState.Usage.CumulativeCountOut;
            streamState.ReadyByteSize -= orderedMessage.Message->ByteSize;
            batch.push_back(std::move(orderedMessage.Message));
        });

    if (!batchLimiter.IsFull()) {
        NotFullBatchDeadline_.store(TInstant::Now() + BatchDuration_);
    }

    // Extraction freed buffer space; regrant connection windows right away so the next
    // PushMessages response carries fresh limits instead of waiting out the offer amortization.
    if (!batch.empty()) {
        for (auto* streamState : extractionStreamStates) {
            RecalculateStreamLimits(*streamState, now, OfferGCTimeout_, &ConnectionIndex_);
        }
    }

    NonemptyStreams_.clear();
    for (auto& [streamId, streamState] : StreamStates_) {
        if (!streamState.Messages.empty()) {
            NonemptyStreams_.push_back(&streamState);
        }

        streamState.LimitUsageState->Update(streamState.Usage);
    }

    return batch;
}

void TInputBuffer::RecalculateStreamLimits(
    TStreamState& streamState,
    TInstant now,
    TDuration gcTimeout,
    TConnectionIndex* connectionIndex,
    TConnectionState* currentOffer)
{
    using THeapElement = std::pair<TConnectionState*, i64>; // (it, currentBucketIndex).

    std::optional<NFlow::TInputBufferDiagnostics> diagnostics;
    if (streamState.LimitUsageState->AreDiagnosticsEnabled()) {
        diagnostics.emplace();
    }

    bool expiredGrant = false;
    std::optional<ssize_t> currentOfferIndex;
    std::vector<THeapElement> heapElements;
    {
        TCompactVector<std::pair<i64, i64>, 16> pendingBuckets;
        i64 pendingInflatedBytes = 0;
        for (auto it = streamState.ConnectionStates.begin(); it != streamState.ConnectionStates.end();) {
            auto& connectionState = it->second;

            // Rate estimation includes expiring offers. Only live connections contribute to usage and grants.
            i64 connectionBytes = 0;
            for (const auto& [minOrderTimestamp, inflatedByteSize] : connectionState.Offer) {
                pendingBuckets.emplace_back(minOrderTimestamp.Underlying(), inflatedByteSize);
                connectionBytes += inflatedByteSize;
            }

            if (now > connectionState.LastActivityTime + gcTimeout) {
                if (connectionState.FreshOffer && !connectionState.Offer.empty() &&
                    connectionState.InflatedByteLimit >= connectionState.Offer.back().second)
                {
                    expiredGrant = true;
                }

                if (int index = connectionState.IndexInConnection; index >= 0) {
                    YT_VERIFY(connectionIndex);

                    auto connectionIt = GetIteratorOrCrash(*connectionIndex, it->first);
                    auto& streams = connectionIt->second;

                    YT_VERIFY(streams[index].State == &connectionState);

                    if (index + 1 != std::ssize(streams)) {
                        streams[index] = streams.back();
                        streams[index].State->IndexInConnection = index;
                    }

                    streams.pop_back();
                    if (streams.empty()) {
                        connectionIndex->erase(connectionIt);
                    }
                }

                streamState.ConnectionStates.erase(it++);
                continue;
            }

            pendingInflatedBytes += connectionBytes;
            connectionState.InflatedByteLimit = 0;
            connectionState.TransferLimit = 0;
            connectionState.FirstInOrder = false;
            if (!connectionState.Offer.empty()) {
                if (&connectionState == currentOffer) {
                    currentOfferIndex = std::ssize(heapElements);
                }

                heapElements.emplace_back(&connectionState, std::ssize(connectionState.Offer) - 1);
            }

            ++it;
        }

        streamState.Usage.PendingInflatedBytes = pendingInflatedBytes;

        streamState.LimitUsageState->SetOfferedInflatedBytesPerSecond(
            streamState.OfferedRateEstimator->EstimateRate(
                pendingBuckets,
                diagnostics ? &diagnostics->OfferedRateEstimate : nullptr));
    }

    // Match the manager's accounting: limit is inflated, so used must be inflated too.
    i64 inflatedUsedBytes = streamState.Usage.GetInflatedInflightBytes(streamState.LimitUsageState->GetInflationPerMessage());
    i64 inflatedLimitBytes = streamState.LimitUsageState->GetLimitBytes();
    streamState.LastRecalculatedLimitBytes = inflatedLimitBytes;
    // Do not allocate small share of buffer to reduce retransmits.
    i64 inflatedFreeBytes = std::max<i64>(GetTransferWindow(inflatedLimitBytes) - inflatedUsedBytes, 0);
    const auto unreserved = std::max<i64>(inflatedFreeBytes - streamState.Usage.ReservedBytes, 0);
    // A sender may return its reservation before spending its share. Check the actual free space at reservation time.
    i64 transferFreeBytes = inflatedFreeBytes;
    // An empty buffer with a positive limit grants the first bucket of a fresh
    // offer: one free byte is enough for the fresh-offer rule.
    if (inflatedUsedBytes == 0 && inflatedLimitBytes > 0) {
        inflatedFreeBytes = std::max<i64>(inflatedFreeBytes, 1);
    }

    if (diagnostics) {
        diagnostics->RecalculationInstant = TInstant::Now();
        diagnostics->LimitBytes = inflatedLimitBytes;
        diagnostics->UsedInflatedBytes = inflatedUsedBytes;
        diagnostics->ReservedBytes = streamState.Usage.ReservedBytes;
        diagnostics->ReadyBytes = streamState.ReadyByteSize;
        diagnostics->NotPersistedBytes = streamState.NotPersistedByteSize;
        diagnostics->InflatedFreeBytes = inflatedFreeBytes;
        diagnostics->OfferingConnectionCount = std::ssize(heapElements);
        streamState.LimitUsageState->PublishInputBufferDiagnostics(std::move(*diagnostics));
    }

    // A returning sender can reclaim an expired grant before its successor polls.
    // Grant the first bucket to the sender that can receive the replacement immediately.
    std::optional<THeapElement> firstBucket;
    if (expiredGrant && currentOfferIndex && inflatedUsedBytes == 0 && inflatedLimitBytes > 0) {
        std::swap(heapElements[*currentOfferIndex], heapElements.back());
        firstBucket = heapElements.back();
        heapElements.pop_back();
    }

    ShuffleRange(heapElements);

    static const auto comparator = [] (const THeapElement& lhs, const THeapElement& rhs) {
        return lhs.first->Offer[lhs.second].first > rhs.first->Offer[rhs.second].first;
    };

    std::priority_queue<THeapElement, std::vector<THeapElement>, decltype(comparator)> heap(comparator, std::move(heapElements));

    bool first = true;
    while ((firstBucket || !heap.empty()) && inflatedFreeBytes > 0) {
        auto [state, currentBucketIndex] = firstBucket ? *firstBucket : heap.top();
        if (firstBucket) {
            firstBucket.reset();
        } else {
            heap.pop();
        }

        static constexpr TTransferDemand EmptyDemand{};
        const auto& request = state->Demand ? *state->Demand : EmptyDemand;
        const auto carried = std::max<i64>(0, request.CarriedInflatedBytes - state->InflatedByteLimit);
        const i64 inflatedBucketSize = state->Offer[currentBucketIndex].second;
        if (inflatedBucketSize > inflatedFreeBytes && !state->FreshOffer) {
            // A stale bucket can straddle the exact end of the prepaid prefix.
            if (carried > 0 && carried <= inflatedFreeBytes) {
                state->InflatedByteLimit += carried;
                inflatedFreeBytes -= carried;
            }
            break;
        }

        state->FirstInOrder |= first;
        first = false;
        state->InflatedByteLimit += inflatedBucketSize;
        inflatedFreeBytes -= inflatedBucketSize;

        // A previously funded prefix consumes no fresh space.
        const auto demand = std::max(request.HeadBytes, request.FreshBytes);
        if (transferFreeBytes > 0 && inflatedBucketSize > carried && request.HeadBytes > 0 && demand > state->TransferLimit) {
            auto grant = std::min(transferFreeBytes, demand - state->TransferLimit);
            if (!heap.empty() && request.HeadInflatedBytes > 0) {
                const auto share = static_cast<__int128>(inflatedBucketSize - carried) * request.HeadBytes / request.HeadInflatedBytes;
                grant = std::min<__int128>(grant, std::max<__int128>(request.HeadBytes, share));
            }
            state->TransferLimit += grant;
            transferFreeBytes -= grant;
        }

        if (currentBucketIndex > 0) {
            heap.push({state, currentBucketIndex - 1});
        }
    }

    if (heap.empty() && inflatedFreeBytes > 0 && !streamState.ConnectionStates.empty()) {
        const i64 inflatedUniformBonusLimit = inflatedFreeBytes / std::ssize(streamState.ConnectionStates);
        const i64 transferBonus = transferFreeBytes / std::ssize(streamState.ConnectionStates);
        for (auto& [_, connectionState] : streamState.ConnectionStates) {
            connectionState.InflatedByteLimit += inflatedUniformBonusLimit;
            connectionState.TransferLimit += transferBonus;
        }
    }
    if (streamState.Usage.ReservedBytes > 0) {
        for (auto& [_, connection] : streamState.ConnectionStates) {
            if (!connection.WantsTransfers) {
                connection.InflatedByteLimit = std::min(connection.InflatedByteLimit, unreserved);
            }
        }
    }
}

const TComputationId& TInputBuffer::GetComputationId()
{
    return ComputationId_;
}

bool TInputBuffer::NeedsMessageSources() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return NeedsMessageSources_;
}

TSystemTimestamp TInputBuffer::GetMinOrderingKey()
{
    return WaitFor(
        BIND(&TInputBuffer::DoGetMinOrderingKey, MakeStrong(this))
            .AsyncVia(SerializedInvoker_)
            .Run())
        .ValueOrThrow();
}

TSystemTimestamp TInputBuffer::DoGetMinOrderingKey()
{
    YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(SerializedInvoker_);
    auto result = InfinitySystemTimestamp;
    StaleBound_ = GetStaleInputBoostBound(TimeProvider_(), StaleInputBoostAge_);
    for (auto& [streamId, streamState] : StreamStates_) {
        if (streamState.Messages.empty()) {
            continue;
        }
        const auto& front = streamState.Messages.front();
        streamState.OrderingParams.Bias = ComputeStreamBias(streamId, front.Message);
        result = std::min(
            result,
            MakeOrderingKey(front.AlignmentTimestamp, front.Message->SystemTimestamp, streamState.OrderingParams, StaleBound_));
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
