#include "parallel_push.h"

#include "public.h"

#include <yt/yt/flow/library/cpp/common/message.h>

#include <yt/yt/core/rpc/channel.h>

#include <yt/yt/library/profiling/summary.h>

namespace NYT::NFlow::NWorker {

using namespace NRpc;
using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

bool IsDiscardedLookahead(const TError& error)
{
    auto discarded = error.FindMatching([] (const TError& cause) {
        try {
            return cause.Attributes().Find<bool>(DiscardedLookaheadAttribute).value_or(false);
        } catch (const std::exception&) {
            return false;
        }
    });
    return discarded.has_value();
}

i64 GetTransferKeyBytes(const TKey& key)
{
    const auto& row = key.Underlying();
    return row.GetCount() ? row.GetSpaceUsed() + row.GetCount() * sizeof(NTableClient::TUnversionedValue) : 0;
}

i64 GetTransferMemory(const TMessage& message, i64 byteSize, i64 keyBytes, i64 wireSize)
{
    // Wire, temporary unpacked row and grouping key can coexist with the input message.
    constexpr i64 RecordOverhead = sizeof(TMessage) + sizeof(TSourcedInputMessage) + 2 * sizeof(TInputMessageConstPtr);
    return InflatedByteSize(byteSize) + wireSize + keyBytes + RecordOverhead +
        message.Payload.Underlying().GetCount() * sizeof(NTableClient::TUnversionedValue);
}

////////////////////////////////////////////////////////////////////////////////

bool TPushBudget::TryCharge(const TOutputMessage& message, i64 wireSize)
{
    // Sparse wide rows can be much larger in memory than on the wire.
    if (wireSize > Limit - Used || message.ByteSize > Limit - DecodedBytes || RecordCount >= RecordLimit) {
        return false;
    }
    if (wireSize > MaxPartSize) {
        if (RecordCount > 0) {
            return false;
        }
        // The connection's semaphore permits one exclusive oversized record.
        Limit = wireSize;
    } else if (Used + wireSize > MaxPartSize * (MaxPushParts / 4)) {
        return false;
    }
    Used += wireSize;
    DecodedBytes += message.ByteSize;
    ++RecordCount;
    return true;
}

i64 TPushBudget::GetRecordSize(const TMessage& message)
{
    // Allow a version header even for a record in a part of its own.
    return TMessageBatchSerializer::GetMessageWireSize(message) + TMessageBatchSerializer::GetHeaderSize();
}

////////////////////////////////////////////////////////////////////////////////

namespace {

constexpr auto ChannelCountPolicy = NProfiling::ESummaryPolicy::Avg | NProfiling::ESummaryPolicy::Max | NProfiling::ESummaryPolicy::Count;

struct TOutgoingAttachment
    : public TSharedRangeHolder
{
    TAsyncSemaphoreGuard Connection;
    TAsyncSemaphoreGuard Worker;
    TAsyncSemaphoreGuard Slot;
    TSharedRef Data;

    TSharedRef GetRef()
    {
        return TSharedRef(Data, MakeStrong(this));
    }

    void OnReceived()
    {
        // Local RPC can share this holder with the staged part until admission.
        // On timeout only destruction of the last transport reference releases the guards.
        Connection.Release();
        Worker.Release();
        Slot.Release();
    }
};

TAsyncSemaphoreGuard AcquireSlots(
    const TAsyncSemaphorePtr& semaphore,
    i64 amount,
    const TCancelableContextPtr& cancelableContext,
    TInstant deadline)
{
    auto future = semaphore->AsyncAcquire(amount);
    if (!future.IsSet()) {
        cancelableContext->PropagateTo(future);
        WaitFor(future.AsVoid().WithDeadline(deadline))
            .ThrowOnError();
    }
    return WaitFor(std::move(future).AsUnique())
        .ValueOrThrow();
}

struct TPushResources
{
    TPushByteWindow WorkerBytes;
    TAsyncSemaphorePtr WorkerSlots;
    TPushByteWindow ConnectionBytes;
    TCancelableContextPtr CancelableContext;
    TInstant Deadline;

    TIntrusivePtr<TOutgoingAttachment> Serialize(TMessageBatchSerializer* serializer) const
    {
        auto size = serializer->GetByteSize();
        auto attachment = New<TOutgoingAttachment>();
        attachment->Connection = ConnectionBytes.Acquire(size, CancelableContext, Deadline);
        attachment->Worker = WorkerBytes.Acquire(size, CancelableContext, Deadline);
        attachment->Slot = AcquireSlots(WorkerSlots, 1, CancelableContext, Deadline);
        THROW_ERROR_EXCEPTION_IF(CancelableContext->IsCanceled() || TInstant::Now() >= Deadline,
            "Push grant expired or canceled");
        attachment->Data = serializer->Finish();
        THROW_ERROR_EXCEPTION_IF(CancelableContext->IsCanceled() || TInstant::Now() >= Deadline,
            "Push grant expired or canceled");
        return attachment;
    }
};

struct TPartRequest
{
    TMessageServiceProxy::TReqStagePartPtr Request;
    TMessageBatchSerializer Serializer;
};

int GetChannelCount(const std::deque<TPushPart>& parts, const TDynamicMessageDistributorSpec& spec)
{
    i64 bytes = 0;
    for (const auto& part : parts) {
        bytes += part.Serializer.GetByteSize();
    }

    // Packing already accounts for batch size. Counting only full-sized parts
    // would delay short tails at job boundaries by an extra round trip.
    const auto target = std::min<i64>(spec.PushPartSize, MaxPushPartSize);
    const auto partSize = std::max<i64>(target, bytes / std::ssize(parts));
    const auto window = std::min<i64>(spec.MaxInFlightBytesPerConnection, spec.MaxInFlightBytes);
    return std::min<i64>({spec.MaxParallelPushes, std::ssize(parts), 1 + (window - 1) / partSize});
}

void SendParts(
    IChannelPtr channel,
    TPushResources resources,
    std::deque<TPartRequest> parts)
{
    while (!parts.empty()) {
        auto& [request, serializer] = parts.front();
        auto attachment = resources.Serialize(&serializer);
        request->Attachments().push_back(attachment->GetRef());
        request->set_byte_size(request->Attachments().front().Size());
        auto future = request->Invoke();
        resources.CancelableContext->PropagateTo(future);
        const auto& responseOrError = WaitFor(future);
        if (!responseOrError.IsOK()) {
            if (channel) {
                channel->Terminate(responseOrError);
            }
            responseOrError.ThrowOnError();
        }
        parts.pop_front();
        attachment->OnReceived();
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void TPushByteWindow::Profile(const NProfiling::TProfiler& profiler, TStringBuf name) const
{
    // An attachment can keep the semaphore alive beyond the RPC and the connection.
    profiler.AddFuncGauge(name, Capacity, [capacity = Capacity.Get()] {
        return capacity->GetUsed();
    });
}

TAsyncSemaphoreGuard TPushByteWindow::Acquire(
    i64 bytes,
    const TCancelableContextPtr& cancelableContext,
    TInstant deadline) const
{
    // Only one variable-size waiter may reach the byte semaphore. Otherwise a
    // stream of smaller acquisitions can consume every release ahead of it.
    auto turn = AcquireSlots(Queue, 1, cancelableContext, deadline);
    return AcquireSlots(Capacity, bytes, cancelableContext, deadline);
}

////////////////////////////////////////////////////////////////////////////////

TParallelPushSender::TParallelPushSender(
    IChannelPtr channel,
    IChannelFactoryPtr channelFactory,
    TPushByteWindow workerBytes,
    TAsyncSemaphorePtr workerSlots,
    const NProfiling::TSensorsOwner& sensorsOwner,
    TStringBuf workerAddress)
    : Channel_(std::move(channel))
    , ChannelFactory_(std::move(channelFactory))
    , WorkerBytes_(std::move(workerBytes))
    , WorkerSlots_(std::move(workerSlots))
    , ConnectionBytes_{New<TAsyncSemaphore>(0, /*enableOverdraft*/ true)}
    , ChannelsPerPush_(sensorsOwner.GetSummary("/multipart_push_channels", ChannelCountPolicy))
    , ChannelsPerJob_(sensorsOwner.GetSummary("/multipart_push_channels_per_job", ChannelCountPolicy))
{
    ConnectionBytes_.Profile(sensorsOwner.GetProfiler().WithTag("destination_worker", workerAddress), "/connection_push_bytes_in_flight");
}

TMessageServiceProxy::TReqPushMessagesPtr TParallelPushSender::PushMessages(int maxPartChannels, TInstant now)
{
    constexpr auto IdleTimeout = TDuration::Seconds(30);
    while (!Channels_.empty() && (std::ssize(Channels_) > maxPartChannels || Channels_.back().LastUsed + IdleTimeout <= now)) {
        Channels_.pop_back();
    }

    return TMessageServiceProxy(Channel_).PushMessages();
}

void TParallelPushSender::ResetChannel(const std::string& address, const TError& error)
{
    if (ChannelFactory_) {
        Channel_->Terminate(error);
        Channel_ = ChannelFactory_->CreateChannel(address);
    }
}

i64 TParallelPushSender::GetGrantedBytes() const
{
    return TInstant::Now() < Deadline_ ? GrantedBytes_ : 0;
}

int TParallelPushSender::GetGrantedRecords() const
{
    return GrantedRecords_;
}

bool TParallelPushSender::HasLookahead() const
{
    return TInstant::Now() < LookaheadDeadline_;
}

void TParallelPushSender::ClearGrants()
{
    GrantedBytes_ = 0;
    GrantedRecords_ = 0;
    Deadline_ = {};
    LookaheadDeadline_ = {};
}

void TParallelPushSender::OnResponse(const NProto::TRspPushMessages& response, TInstant startTime, bool usedLookahead)
{
    GrantedBytes_ = response.granted_bytes();
    GrantedRecords_ = response.granted_records();
    // A carried grant keeps its original deadline even if another slot was just granted.
    const auto lifetime = response.has_grant_lifetime_us() ? TDuration::MicroSeconds(response.grant_lifetime_us()) : PushGrantLifetime;
    Deadline_ = usedLookahead ? LookaheadDeadline_ : startTime + lifetime;
    LookaheadDeadline_ = response.granted_lookahead() ? startTime + lifetime : TInstant::Zero();
}

std::vector<TFuture<void>> TParallelPushSender::Start(
    const TMessageServiceProxy::TReqPushMessagesPtr& request,
    std::deque<TPushPart> parts,
    const TDynamicMessageDistributorSpecPtr& spec,
    const std::string& address,
    const IInvokerPtr& invoker,
    const TCancelableContextPtr& cancelableContext,
    bool lookahead)
{
    if (parts.empty()) {
        return {};
    }

    std::vector<TFuture<void>> futures;
    try {
        ConnectionBytes_.Capacity->SetTotal(spec->MaxInFlightBytesPerConnection);
        TPushResources resources{
            .WorkerBytes = WorkerBytes_,
            .WorkerSlots = WorkerSlots_,
            .ConnectionBytes = ConnectionBytes_,
            .CancelableContext = cancelableContext,
            .Deadline = lookahead ? LookaheadDeadline_ : Deadline_,
        };
        if (parts.size() == 1) {
            YT_VERIFY(!lookahead);

            request->Attachments().push_back(resources.Serialize(&parts.front().Serializer)->GetRef());
            return {};
        }

        request->set_part_count(parts.size());
        const int channelCount = GetChannelCount(parts, *spec);
        const int channelsPerJob = std::min(channelCount, spec->MaxParallelPushesPerJob);
        std::vector<std::deque<TPartRequest>> queues(channelCount);
        NProfiling::TSummarySnapshot<double> jobChannels;
        int partIndex = 0;
        int jobStart = 0;
        int firstChannel = 0;
        for (const auto& job : request->jobs()) {
            int jobEnd = jobStart + job.message_count();
            int jobPartIndex = 0;
            while (!parts.empty() && parts.front().FirstRecord < jobEnd) {
                auto& [firstRecord, serializer, memorySize] = parts.front();
                const auto index = (firstChannel + jobPartIndex++ % channelsPerJob) % channelCount;
                if (index >= std::ssize(Channels_)) {
                    Channels_.resize(index + 1);
                }
                auto& channel = Channels_[index].Channel;
                if (!channel) {
                    channel = ChannelFactory_ ? ChannelFactory_->CreateChannel(address) : Channel_;
                }
                auto part = TMessageServiceProxy(channel).StagePart();
                part->SetTimeout(spec->PushMessagesTimeout);
                *part->mutable_connection_id() = request->connection_id();
                part->set_attempt(request->attempt());
                part->set_part_index(partIndex++);
                part->set_part_count(request->part_count());
                part->set_first_record(firstRecord);
                part->set_memory_size(memorySize);
                part->set_record_count(serializer.GetMessageCount());
                if (firstRecord + serializer.GetMessageCount() <= jobEnd) {
                    *part->mutable_job_id() = job.job_id();
                }
                queues[index].push_back({std::move(part), std::move(serializer)});
                parts.pop_front();
            }
            const auto used = std::min(jobPartIndex, channelsPerJob);
            if (job.message_count() > 0) {
                // A job packed into the previous job's last part fits there in full.
                jobChannels.Record(std::max(1, used));
            }
            firstChannel = (firstChannel + used) % channelCount;
            jobStart = jobEnd;
        }
        YT_VERIFY(parts.empty());

        futures.reserve(queues.size());
        for (int index = 0; index < std::ssize(queues); ++index) {
            if (!queues[index].empty()) {
                futures.push_back(BIND(&SendParts, ChannelFactory_ ? Channels_[index].Channel : nullptr, resources, Passed(std::move(queues[index])))
                        .AsyncVia(invoker)
                        .Run());
            }
        }
        ChannelsPerPush_.Record(std::ssize(futures));
        ChannelsPerJob_.RecordBatch(jobChannels.Count(), jobChannels.Sum(), jobChannels.Min(), jobChannels.Max(), jobChannels.Last());
    } catch (const std::exception& ex) {
        // Drain any queues already dispatched together with the launch error.
        futures.push_back(MakeFuture<void>(TError(ex)));
    }
    return futures;
}

TError TParallelPushSender::Finish(std::vector<TFuture<void>> futures)
{
    if (futures.empty()) {
        return {};
    }

    try {
        const auto channelCount = std::ssize(futures);
        auto results = WaitFor(AllSet(std::move(futures)))
            .ValueOrThrow();

        // An intentional discard on one channel must not mask a failure on another.
        const TError* failure = nullptr;
        for (const auto& result : results) {
            if (!result.IsOK()) {
                failure = &result;

                if (!IsDiscardedLookahead(result)) {
                    break;
                }
            }
        }

        if (failure) {
            failure->ThrowOnError();
        }

        // Jobs fill consecutive channels from zero. Only that prefix was in use.
        auto now = TInstant::Now();
        for (int index = 0; index < channelCount; ++index) {
            Channels_[index].LastUsed = now;
        }
    } catch (const std::exception& ex) {
        Channels_.clear();
        return TError(ex);
    }
    return {};
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
