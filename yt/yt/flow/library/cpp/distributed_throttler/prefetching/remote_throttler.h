#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/status_profiler/public.h>

#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/rpc/public.h>

#include <library/cpp/yt/system/spin_lock.h>

namespace NYT::NFlow::NDistributedThrottler {

////////////////////////////////////////////////////////////////////////////////

//! Forwards Throttle() to a remote TDistributedThrottlerService over RPC;
//! the returned future resolves when the server grants the quota.
//! Synchronous methods can't be answered without a round-trip, so they
//! return pessimistic defaults. Wrap with TPrefetchingThrottler.
class TRemoteThrottler
    : public NConcurrency::IThroughputThrottler
{
public:
    TRemoteThrottler(
        NRpc::IChannelPtr channel,
        TThrottlerId throttlerName,
        std::string clientId,
        TDuration rpcTimeout,
        std::function<TPriority()> priorityProvider,
        std::function<TQuotaClassId()> quotaClassProvider,
        IStatusErrorStatePtr errorState,
        NLogging::TLogger logger);

    TRemoteThrottler(
        std::function<NRpc::IChannelPtr()> channelProvider,
        TThrottlerId throttlerName,
        std::string clientId,
        TDuration rpcTimeout,
        std::function<TPriority()> priorityProvider,
        std::function<TQuotaClassId()> quotaClassProvider,
        IStatusErrorStatePtr errorState,
        NLogging::TLogger logger);

    TFuture<void> GetFailureFuture() const;

    TFuture<void> Throttle(i64 amount) override;

    bool TryAcquire(i64 amount) override;
    i64 TryAcquireAvailable(i64 amount) override;
    void Acquire(i64 amount) override;
    void Release(i64 amount) override;
    bool IsOverdraft() override;

    i64 GetQueueTotalAmount() const override;
    TDuration GetEstimatedOverdraftDuration() const override;
    i64 GetAvailable() const override;

private:
    const NRpc::IChannelPtr Channel_;
    const TThrottlerId ThrottlerName_;
    const std::string ClientId_;
    const TDuration RpcTimeout_;
    const std::function<TPriority()> PriorityProvider_;
    const std::function<TQuotaClassId()> QuotaClassProvider_;
    const IStatusErrorStatePtr ErrorState_;
    const NLogging::TLogger Logger_;
    const TPromise<void> FailurePromise_ = NewPromise<void>();
    YT_DECLARE_SPIN_LOCK(TSpinLock, StatusLock_);

    void OnQuotaResponse(const TError& error);
};

DEFINE_REFCOUNTED_TYPE(TRemoteThrottler);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NDistributedThrottler
