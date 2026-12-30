#pragma once

#include "proportional_runner_policy.h"

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <chrono>
#include <condition_variable>
#include <functional>
#include <list>
#include <map>
#include <mutex>
#include <thread>

namespace NYql::NTaskRunnerProxy {

namespace NPrivate {

struct TProportionalRefillRetry {
    using TClock = std::chrono::steady_clock;
    using TTime = TClock::time_point;

    TTime LastFailure;
    std::chrono::seconds Delay{};

    void Failed(TTime now);
    TTime ReadyAt() const;
};

} // namespace NPrivate

// A process is issued once. The launch callback gives the child its own lease and
// handles partial launches. IsAlive must be nonblocking; all other callbacks run
// outside the pool mutex. The stop callback closes, kills and reaps one child.
template <class TProcess, class TLease>
class TProportionalRunnerPool {
    using TKey = TProportionalRunnerKey;
    using TClock = std::chrono::steady_clock;
    using TTime = TClock::time_point;

public:
    struct TCallbacks {
        std::function<TLease(const TKey&)> Pin;
        std::function<TProcess(const TKey&, const TLease&)> Launch;
        std::function<bool(TProcess&)> IsAlive;
        std::function<void(TProcess&)> Stop;
    };

    TProportionalRunnerPool(
        int budget,
        ui32 window,
        TMaybe<TKey> bootstrap,
        const NMonitoring::TDynamicCounterPtr& root,
        TCallbacks callbacks);
    ~TProportionalRunnerPool();

    void BeginShutdown();

    TProcess Acquire(const TKey& key);

    // A demand-side preparation error already closed the pipes. Preserve its
    // exception and ownership even if a cleanup queue node cannot be allocated.
    void Retire(TProcess process) noexcept;

private:
    struct TJob {
        TProcess Process;
        TTime QueuedAt;
        bool FromFailedPreparation = false;
    };
    using TJobs = std::list<TJob>;

    struct TBucket {
        TLease Lease;
        TJobs Idle;
    };
    using TBuckets = std::map<TKey, TBucket>;

    const int Budget;
    TProportionalRunnerPolicy Policy;
    const TCallbacks Callbacks;
    using TCounter = NMonitoring::TDynamicCounters::TCounterPtr;
    const TCounter InPool, Pending, Hits, Misses, MissesWithoutTarget, DelayCount, DelayUs, Evictions, Errors;

    std::mutex Mutex;
    std::condition_variable Wake;
    TBuckets Buckets;
    std::map<TKey, NPrivate::TProportionalRefillRetry> Retries;
    TMaybe<TKey> LastKey;
    bool Reserved = false;
    int IdleCount = 0;
    // Includes failed preparations already in StopBatch.
    int PendingDemandStops = 0;
    TJobs PendingStops;
    bool Closing = false;
    std::thread Worker;

    int GetQuota(const TKey& key) const;
    bool NeedsRunner(const TKey& key) const;
    void CheckCanAcquire() const;

    TLease Pin(const TKey& key);
    TLease RememberLease(const TKey& key, const TLease& lease);

    void RemoveIdle();
    void Enqueue(TJobs* source, typename TJobs::iterator job);
    void Evict(TJobs* idle, typename TJobs::iterator job);
    bool IsAlive(TProcess& process) const noexcept;
    void RecordFailure(const TKey& key);
    void RetireIdle();
    void ReapDead();

    void StopOne(TProcess& process) noexcept;
    void StopBatch(TJobs* batch);

    bool Reserve(TTime now, TTime* wakeAt);
    bool MayLaunch(const TKey& key) const;
    void LaunchIfNeeded(const TKey& key, TLease* lease, TJobs* job);
    void Refill(const TKey& key);
    void Serve();
};

} // namespace NYql::NTaskRunnerProxy

#define PROPORTIONAL_RUNNER_POOL_INL_H_
#include "proportional_runner_pool-inl.h"
#undef PROPORTIONAL_RUNNER_POOL_INL_H_
