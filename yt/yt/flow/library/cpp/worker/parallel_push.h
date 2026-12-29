#pragma once

#include <yt/yt/flow/library/cpp/common/message_batch.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/common/worker/message_service_proxy.h>

#include <yt/yt/core/actions/cancelable_context.h>

#include <yt/yt/core/compression/public.h>

#include <yt/yt/core/concurrency/async_semaphore.h>

#include <yt/yt/library/profiling/sensors_owner/sensors_owner.h>

#include <algorithm>

namespace NYT::NFlow::NWorker {

////////////////////////////////////////////////////////////////////////////////

constexpr int MaxPushParts = 256;
constexpr int MaxPushRecords = 100'000;
constexpr i64 MaxPushPartSize = 32_MB;
constexpr i64 MaxPushBytes = 384_MB;
constexpr auto PushGrantLifetime = TDuration::Seconds(10);
constexpr const char* DiscardedLookaheadAttribute = "discarded_lookahead";

bool IsDiscardedLookahead(const TError& error);

i64 GetTransferKeyBytes(const TKey& key);
i64 GetTransferMemory(const TMessage& message, i64 byteSize, i64 keyBytes, i64 wireSize);

////////////////////////////////////////////////////////////////////////////////

struct TPushBudget
{
    i64 Limit = 0;
    int RecordLimit = 0;
    i64 MaxPartSize = 0;
    i64 Used = 0;
    i64 DecodedBytes = 0;
    int RecordCount = 0;
    bool Full = false;

    bool TryCharge(const TOutputMessage& message, i64 wireSize);

    static i64 GetRecordSize(const TMessage& message);
};

struct TPushPart
{
    int FirstRecord = 0;
    TMessageBatchSerializer Serializer;
    i64 MemorySize = 0;
};

struct TPushByteWindow
{
    const NConcurrency::TAsyncSemaphorePtr Capacity;
    const NConcurrency::TAsyncSemaphorePtr Queue = New<NConcurrency::TAsyncSemaphore>(1);

    void Profile(const NProfiling::TProfiler& profiler, TStringBuf name) const;

    NConcurrency::TAsyncSemaphoreGuard Acquire(
        i64 bytes,
        const TCancelableContextPtr& cancelableContext,
        TInstant deadline) const;
};

class TParallelPushSender
{
public:
    TParallelPushSender(
        NRpc::IChannelPtr channel,
        NRpc::IChannelFactoryPtr channelFactory,
        TPushByteWindow workerBytes,
        NConcurrency::TAsyncSemaphorePtr workerSlots,
        const NProfiling::TSensorsOwner& sensorsOwner = {},
        TStringBuf workerAddress = {});

    TMessageServiceProxy::TReqPushMessagesPtr PushMessages(int maxPartChannels, TInstant now = TInstant::Now());
    void ResetChannel(const std::string& address, const TError& error);

    std::vector<TFuture<void>> Start(
        const TMessageServiceProxy::TReqPushMessagesPtr& request,
        std::deque<TPushPart> parts,
        const TDynamicMessageDistributorSpecPtr& spec,
        const std::string& address,
        const IInvokerPtr& invoker,
        const TCancelableContextPtr& cancelableContext,
        bool lookahead);
    TError Finish(std::vector<TFuture<void>> futures);

    void OnResponse(const NProto::TRspPushMessages& response, TInstant startTime, bool usedLookahead = false);
    void ClearGrants();
    bool HasLookahead() const;
    i64 GetGrantedBytes() const;
    int GetGrantedRecords() const;

private:
    struct TPartChannel
    {
        NRpc::IChannelPtr Channel;
        TInstant LastUsed;
    };

private:
    NRpc::IChannelPtr Channel_;
    const NRpc::IChannelFactoryPtr ChannelFactory_;
    const TPushByteWindow WorkerBytes_;
    const NConcurrency::TAsyncSemaphorePtr WorkerSlots_;
    const TPushByteWindow ConnectionBytes_;
    const NProfiling::TSummary ChannelsPerPush_;
    const NProfiling::TSummary ChannelsPerJob_;
    std::vector<TPartChannel> Channels_;
    i64 GrantedBytes_ = 0;
    int GrantedRecords_ = 0;
    TInstant Deadline_;
    TInstant LookaheadDeadline_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
