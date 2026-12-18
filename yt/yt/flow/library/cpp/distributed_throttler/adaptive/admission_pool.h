#pragma once

#include "class_limits.h"

#include <yt/yt/flow/library/cpp/distributed_throttler/weighted_fair_queue_scheduler.h>

#include <yt/yt/flow/library/cpp/status_profiler/public.h>

#include <yt/yt/core/concurrency/public.h>

#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/library/profiling/sensor.h>

#include <library/cpp/yt/system/spin_lock.h>

#include <util/system/guard.h>

#include <functional>
#include <map>
#include <memory>
#include <optional>

namespace NYT::NFlow::NDistributedThrottler {

////////////////////////////////////////////////////////////////////////////////

//! Owns partition queues and admission for a named throttler on one worker.
class TInputAdmissionPool
    : public TRefCounted
{
public:
    struct TClientState;
    using TClientStatePtr = std::shared_ptr<TClientState>;

    //! |invoker| must serialize all admission and heartbeat callbacks.
    TInputAdmissionPool(
        IInvokerPtr invoker,
        NLogging::TLogger logger,
        TClosure onFirstDemand,
        NProfiling::TProfiler profiler = {});
    ~TInputAdmissionPool() override;

    TClientStatePtr RegisterClient(
        std::string clientId,
        std::function<TQuotaClassId()> classProvider,
        std::function<TPriority()> priorityProvider,
        std::string computationId = {},
        IStatusErrorStatePtr controlRpcErrorState = {});
    void UnregisterClient(const TClientStatePtr& client);

    TFuture<void> Throttle(const TClientStatePtr& client, i64 amount);
    bool TryAcquire(const TClientStatePtr& client, i64 amount);
    i64 TryAcquireAvailable(const TClientStatePtr& client, i64 amount);
    void Acquire(const TClientStatePtr& client, i64 amount);
    void Release(i64 amount);
    bool IsOverdraft() const;
    i64 GetAvailable() const;
    double GetAllocatedRate() const;
    TDuration GetEstimatedOverdraftDuration(const TClientStatePtr& client) const;
    i64 GetQueueTotalAmount(const TClientStatePtr& client) const;

    //! Must run on the pool invoker.
    bool ApplyRate(
        TDuration deadline,
        std::optional<double> rate,
        const THashMap<TQuotaClassId, double>& classWeights,
        const THashMap<std::string, double>& clientWeights);

    //! Returns the current progress of each registered client.
    std::vector<TPartitionSample> SampleProgress();

    TFuture<void> GetFailureFuture() const;
    void SetError(TError error);
    void SetControlRpcError(TError error);
    void Reconfigure(TDynamicThrottlerSpecPtr spec);

private:
    struct TPendingRequest;

    using TOrder = std::pair<double, ui64>;

    struct TClass
    {
        std::map<TOrder, TClientStatePtr> Ready;
        double VirtualTime = 0;
    };

    struct TRateGrant
    {
        std::optional<double> Rate = 0;
        TDuration Deadline = TDuration::Max();

        bool IsUnlimitedAt(TDuration now) const;
        double GetRefillRate() const;
    };

    const IInvokerPtr Invoker_;
    const NLogging::TLogger Logger;
    const NProfiling::TProfiler ClassProfiler_;
    const NProfiling::TCounter DefaultGranted_;
    const TPromise<void> Failure_ = NewPromise<void>();

    std::atomic<i64> NextClientId_ = 0;
    TWeightedFairQueueScheduler ClassScheduler_;
    THashMap<TQuotaClassId, TClass> Classes_;
    ui64 NextSequence_ = 0;
    THashMap<std::string, TClientStatePtr> Clients_;
    TError ControlRpcError_;

    // Orders synchronous acquisitions against new async requests and grant updates.
    YT_DECLARE_SPIN_LOCK(TSpinLock, AdmissionLock_);
    TClosure OnFirstDemand_;
    TRateGrant Grant_;
    i64 PendingRequestCount_ = 0;
    THashMap<TQuotaClassId, NProfiling::TCounter> GrantedByClass_;

    mutable long double Available_ = 0;
    mutable TDuration LastUpdated_ = TDuration::Zero();
    TDuration BucketPeriod_ = TDuration::Zero();
    NConcurrency::TDelayedExecutorCookie QuotaAvailableCookie_;
    std::optional<double> Limit_ = 0;

    void NotifyFirstDemand(TGuard<TSpinLock> guard);
    i64 TryAcquireImpl(const TClientStatePtr& client, i64 amount, bool allowOverdraft);
    long double GetBucketCapacityLocked() const;
    void AccountAdmissionLocked(const TClientStatePtr& client, const TQuotaClassId& classId, i64 amount);
    void AccountDequeue(const TClientStatePtr& client, i64 amount);
    void AccountDequeueLocked(const TClientStatePtr& client, i64 amount);
    void RefreshHead(const TClientStatePtr& client);
    void RefreshClass(const TQuotaClassId& classId);
    void Enqueue(const TClientStatePtr& client, const std::shared_ptr<TPendingRequest>& request);
    void RemoveClient(const TClientStatePtr& client);
    void SetGrant(TRateGrant grant, TDuration bucketPeriod);
    void UpdateAvailableLocked(TDuration now) const;
    void OnQuotaAvailable(bool aborted);
    void Drain();
};

DEFINE_REFCOUNTED_TYPE(TInputAdmissionPool);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NDistributedThrottler
