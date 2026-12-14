#ifndef PROPORTIONAL_RUNNER_POOL_INL_H_
#error "Direct inclusion of this file is not allowed, include proportional_runner_pool.h"
// For code completion when editing this file directly.
#include "proportional_runner_pool.h"
#endif

#include <yt/yt/core/misc/collection_helpers.h>

#include <yql/essentials/utils/log/log.h>

#include <util/generic/yexception.h>

#include <algorithm>
#include <iterator>

namespace NYql::NTaskRunnerProxy {

namespace NPrivate {

inline void TProportionalRefillRetry::Failed(TTime now)
{
    using std::chrono::seconds;
    Delay = !Delay.count() || now - LastFailure >= seconds(60)
        ? seconds(1)
        : std::min(seconds(30), Delay * 2);
    LastFailure = now;
}

inline TProportionalRefillRetry::TTime TProportionalRefillRetry::ReadyAt() const
{
    return Delay.count() ? LastFailure + Delay : TTime::min();
}

} // namespace NPrivate

template <class TProcess, class TLease>
TProportionalRunnerPool<TProcess, TLease>::TProportionalRunnerPool(
    int budget,
    ui32 window,
    TMaybe<TKey> bootstrap,
    const NMonitoring::TDynamicCounterPtr& root,
    TCallbacks callbacks)
    : Budget(budget)
    , Policy(budget, window, std::move(bootstrap))
    , Callbacks(std::move(callbacks))
    , InPool(root->GetCounter("ProcessesInPool"))
    , Pending(root->GetCounter("ProcessesPendingStop"))
    , Hits(root->GetCounter("PoolAcquireHits", /*derivative=*/true))
    , Misses(root->GetCounter("PoolAcquireMisses", /*derivative=*/true))
    , MissesWithoutTarget(root->GetCounter("PoolAcquireMissesWithoutTarget", /*derivative=*/true))
    , DelayCount(root->GetCounter("PoolStopDelayCount", /*derivative=*/true))
    , DelayUs(root->GetCounter("PoolStopDelayTotalUs", /*derivative=*/true))
    , Evictions(root->GetCounter("PoolPolicyEvictions", /*derivative=*/true))
    , Errors(root->GetCounter("PoolRefillErrors", /*derivative=*/true))
{
    try {
        for (const auto& [key, target] : Policy.GetTargets()) {
            auto& bucket = Buckets[key];
            Retries.try_emplace(key);
            bucket.Lease = Callbacks.Pin(key);
            for (int i = 0; i < target; ++i) {
                // Allocate the node before launch so the child can be spliced into the idle queue.
                TJobs job(1);
                job.front().Process = Callbacks.Launch(key, bucket.Lease);
                bucket.Idle.splice(bucket.Idle.end(), job);
                ++IdleCount;
                ++*InPool;
            }
        }
        Worker = std::thread([this] { Serve(); });
    } catch (...) {
        RetireIdle();
        StopBatch(&PendingStops);
        throw;
    }
}

template <class TProcess, class TLease>
TProportionalRunnerPool<TProcess, TLease>::~TProportionalRunnerPool()
{
    BeginShutdown();
    Worker.join();
}

template <class TProcess, class TLease>
void TProportionalRunnerPool<TProcess, TLease>::BeginShutdown()
{
    {
        std::lock_guard guard(Mutex);
        Closing = true;
    }
    Wake.notify_one();
}

template <class TProcess, class TLease>
void TProportionalRunnerPool<TProcess, TLease>::CheckCanAcquire() const
{
    Y_ENSURE(!Closing, "Proportional runner pool is shutting down");
    // Allow a short burst even without a warm pool. Already admitted requests can still retire.
    const int limit = std::max(8, Budget);
    if (PendingDemandStops >= limit) {
        ythrow yexception() << "DQ runner cleanup backlog: " << PendingDemandStops
            << " failed preparations awaiting cleanup (limit " << limit << ")";
    }
}

template <class TProcess, class TLease>
TProcess TProportionalRunnerPool<TProcess, TLease>::Acquire(const TKey& key)
{
    // Release the leases after unlocking because their cleanup may touch the filesystem.
    TBuckets released;
    TLease lease;
    TProcess result;
    {
        TLease pinned;
        std::unique_lock guard(Mutex);
        CheckCanAcquire();
        // Only count demand once its executable is pinned.
        auto existing = Buckets.find(key);
        if (existing == Buckets.end() || !existing->second.Lease) {
            guard.unlock();
            pinned = Pin(key);
            guard.lock();
            CheckCanAcquire();
        }
        // This request can be the one that first admits the key.
        const bool hadTarget = GetQuota(key) > 0;
        Policy.Observe(key);
        for (const auto& [targetKey, _] : Policy.GetTargets()) {
            Retries.try_emplace(targetKey);
            Buckets.try_emplace(targetKey);
        }
        auto bucket = Buckets.find(key);
        if (bucket != Buckets.end()) {
            if (!bucket->second.Lease) {
                bucket->second.Lease = pinned;
            }
            lease = bucket->second.Lease;
            auto& idle = bucket->second.Idle;
            while (!idle.empty()) {
                if (IsAlive(idle.front().Process)) {
                    result = std::move(idle.front().Process);
                    idle.pop_front();
                    RemoveIdle();
                    break;
                }
                RecordFailure(key);
                Evict(&idle, idle.begin());
            }
        } else {
            lease = std::move(pinned);
        }
        ++*(result ? Hits : Misses);
        if (!result && !hadTarget) {
            ++*MissesWithoutTarget;
        }
        for (auto it = Buckets.begin(); it != Buckets.end();) {
            auto current = it++;
            const int target = GetQuota(current->first);
            auto& idle = current->second.Idle;
            while (std::ssize(idle) > target) {
                Evict(&idle, std::prev(idle.end()));
                ++*Evictions;
            }
            if (!target) {
                released.insert(Buckets.extract(current));
            }
        }
        for (auto it = Retries.begin(); it != Retries.end();) {
            if (!Buckets.contains(it->first) && !Policy.HasRecentDemand(it->first) && !(Reserved && it->first == *LastKey)) {
                it = Retries.erase(it);
            } else {
                ++it;
            }
        }
    }
    Wake.notify_one();
    released.clear();
    if (result) {
        return result;
    }
    result = Callbacks.Launch(key, lease);
    // Selection can return to this key during a slow cold launch.
    RememberLease(key, lease);
    return result;
}

template <class TProcess, class TLease>
void TProportionalRunnerPool<TProcess, TLease>::Retire(TProcess process) noexcept
{
    TJobs job;
    try {
        job.emplace_back();
    } catch (...) {
        StopOne(process);
        return;
    }
    job.front().Process = std::move(process);
    {
        std::lock_guard guard(Mutex);
        if (!Closing) {
            job.front().FromFailedPreparation = true;
            Enqueue(&job, job.begin());
            ++PendingDemandStops;
        }
    }
    if (job.empty()) {
        Wake.notify_one();
    } else {
        StopOne(job.front().Process);
    }
}

template <class TProcess, class TLease>
int TProportionalRunnerPool<TProcess, TLease>::GetQuota(const TKey& key) const
{
    const auto& targets = Policy.GetTargets();
    auto it = targets.find(key);
    return it == targets.end() ? 0 : it->second;
}

template <class TProcess, class TLease>
bool TProportionalRunnerPool<TProcess, TLease>::NeedsRunner(const TKey& key) const
{
    auto it = Buckets.find(key);
    return !Closing && IdleCount < Budget && it != Buckets.end()
        && std::ssize(it->second.Idle) < GetQuota(key);
}

template <class TProcess, class TLease>
TLease TProportionalRunnerPool<TProcess, TLease>::Pin(const TKey& key)
{
    try {
        return Callbacks.Pin(key);
    } catch (...) {
        // A concurrent pin may have succeeded just before cache eviction.
        std::lock_guard guard(Mutex);
        auto it = Buckets.find(key);
        if (it != Buckets.end() && it->second.Lease) {
            return it->second.Lease;
        }
        throw;
    }
}

template <class TProcess, class TLease>
TLease TProportionalRunnerPool<TProcess, TLease>::RememberLease(const TKey& key, const TLease& lease)
{
    // A concurrent demand or warm launch may have pinned the same key.
    // Release the losing lease after unlocking.
    std::lock_guard guard(Mutex);
    auto it = Buckets.find(key);
    if (it != Buckets.end() && !Closing) {
        if (!it->second.Lease) {
            it->second.Lease = lease;
        }
        return it->second.Lease;
    }
    return lease;
}

template <class TProcess, class TLease>
void TProportionalRunnerPool<TProcess, TLease>::RemoveIdle()
{
    --IdleCount;
    --*InPool;
}

template <class TProcess, class TLease>
void TProportionalRunnerPool<TProcess, TLease>::Enqueue(TJobs* source, typename TJobs::iterator job)
{
    job->QueuedAt = TClock::now();
    PendingStops.splice(PendingStops.end(), *source, job);
    ++*Pending;
}

template <class TProcess, class TLease>
void TProportionalRunnerPool<TProcess, TLease>::Evict(TJobs* idle, typename TJobs::iterator job)
{
    RemoveIdle();
    Enqueue(idle, job);
}

template <class TProcess, class TLease>
bool TProportionalRunnerPool<TProcess, TLease>::IsAlive(TProcess& process) const noexcept
{
    try {
        return Callbacks.IsAlive(process);
    } catch (...) {
        return false;
    }
}

template <class TProcess, class TLease>
void TProportionalRunnerPool<TProcess, TLease>::RecordFailure(const TKey& key)
{
    ++*Errors;
    if (auto it = Retries.find(key); it != Retries.end()) {
        it->second.Failed(TClock::now());
    }
}

template <class TProcess, class TLease>
void TProportionalRunnerPool<TProcess, TLease>::RetireIdle()
{
    for (auto& [_, bucket] : Buckets) {
        while (!bucket.Idle.empty()) {
            Evict(&bucket.Idle, bucket.Idle.begin());
        }
    }
}

template <class TProcess, class TLease>
void TProportionalRunnerPool<TProcess, TLease>::ReapDead()
{
    for (auto& [key, bucket] : Buckets) {
        for (auto it = bucket.Idle.begin(); it != bucket.Idle.end();) {
            auto job = it++;
            if (!IsAlive(job->Process)) {
                RecordFailure(key);
                Evict(&bucket.Idle, job);
            }
        }
    }
}

template <class TProcess, class TLease>
void TProportionalRunnerPool<TProcess, TLease>::StopOne(TProcess& process) noexcept
{
    try {
        Callbacks.Stop(process);
    } catch (...) {
        // Failure to stop this child must not strand the remaining batch.
    }
}

template <class TProcess, class TLease>
void TProportionalRunnerPool<TProcess, TLease>::StopBatch(TJobs* batch)
{
    while (!batch->empty()) {
        auto& job = batch->front();
        *DelayUs += std::chrono::duration_cast<std::chrono::microseconds>(TClock::now() - job.QueuedAt).count();
        ++*DelayCount;
        StopOne(job.Process);
        const bool fromFailedPreparation = job.FromFailedPreparation;
        batch->pop_front();
        if (fromFailedPreparation) {
            std::lock_guard guard(Mutex);
            --PendingDemandStops;
        }
        --*Pending;
    }
}

template <class TProcess, class TLease>
bool TProportionalRunnerPool<TProcess, TLease>::Reserve(TTime now, TTime* wakeAt)
{
    if (IdleCount >= Budget) {
        return false;
    }
    auto it = LastKey ? Buckets.upper_bound(*LastKey) : Buckets.begin();
    for (auto remaining = std::ssize(Buckets); remaining > 0; --remaining, ++it) {
        if (it == Buckets.end()) {
            it = Buckets.begin();
        }
        const auto& key = it->first;
        if (NeedsRunner(key)) {
            const auto& retry = NYT::GetOrCrash(Retries, key);
            const auto readyAt = retry.ReadyAt();
            if (readyAt <= now) {
                try {
                    LastKey = key;
                } catch (...) {
                    RecordFailure(key);
                    *wakeAt = std::min(*wakeAt, retry.ReadyAt());
                    continue;
                }
                Reserved = true;
                return true;
            }
            *wakeAt = std::min(*wakeAt, readyAt);
        }
    }
    return false;
}

template <class TProcess, class TLease>
bool TProportionalRunnerPool<TProcess, TLease>::MayLaunch(const TKey& key) const
{
    return NeedsRunner(key) && NYT::GetOrCrash(Retries, key).ReadyAt() <= TClock::now();
}

template <class TProcess, class TLease>
void TProportionalRunnerPool<TProcess, TLease>::LaunchIfNeeded(const TKey& key, TLease* lease, TJobs* job)
{
    {
        std::lock_guard guard(Mutex);
        if (!MayLaunch(key)) {
            return;
        }
        *lease = NYT::GetOrCrash(Buckets, key).Lease;
    }
    if (!*lease) {
        *lease = Pin(key);
        *lease = RememberLease(key, *lease);
        // Pin may touch the filesystem while demand changes.
        std::lock_guard guard(Mutex);
        if (!MayLaunch(key)) {
            return;
        }
    }
    // Preallocate the node so a successful launch can transfer ownership with splice.
    job->emplace_back();
    job->front().Process = Callbacks.Launch(key, *lease);
}

template <class TProcess, class TLease>
void TProportionalRunnerPool<TProcess, TLease>::Refill(const TKey& key)
{
    TLease lease;
    TJobs job;
    bool failed = false;
    try {
        LaunchIfNeeded(key, &lease, &job);
    } catch (...) {
        failed = true;
        try {
            YQL_CLOG(WARN, ProviderDq) << "Failed to refill runner pool: executable="
                << (key.ObjectId.empty() ? TStringBuf("<builtin>") : TStringBuf(key.ObjectId))
                << ", porto=" << key.EnablePorto << ", memory_limit=" << key.MemoryLimit
                << ", layer=" << key.Layer << ": " << CurrentExceptionMessage();
        } catch (...) {
            // Even if formatting the diagnostic fails, release the reservation and apply backoff.
        }
    }
    std::lock_guard guard(Mutex);
    Reserved = false;
    if (!Buckets.contains(key) && !Policy.HasRecentDemand(key)) {
        Retries.erase(key);
    }
    if (failed) {
        if (!Closing) {
            RecordFailure(key);
        }
    } else if (!job.empty()) {
        if (NeedsRunner(key)) {
            if (IsAlive(job.front().Process)) {
                auto& bucket = NYT::GetOrCrash(Buckets, key);
                if (!bucket.Lease) {
                    // The key could have left and reentered selection during launch.
                    bucket.Lease = lease;
                }
                bucket.Idle.splice(bucket.Idle.end(), job);
                ++IdleCount;
                ++*InPool;
                return;
            }
            RecordFailure(key);
        }
        Enqueue(&job, job.begin());
    }
}

template <class TProcess, class TLease>
void TProportionalRunnerPool<TProcess, TLease>::Serve()
{
    auto scanAt = TClock::now() + std::chrono::seconds(1);
    for (;;) {
        TJobs batch;
        bool refill = false;
        {
            std::unique_lock lock(Mutex);
            if (Closing) {
                RetireIdle();
                if (PendingStops.empty()) {
                    return;
                }
            } else {
                const auto now = TClock::now();
                if (now >= scanAt) {
                    ReapDead();
                    scanAt = now + std::chrono::seconds(1);
                }
                auto wakeAt = scanAt;
                refill = Reserve(now, &wakeAt);
                if (!refill && PendingStops.empty()) {
                    Wake.wait_until(lock, wakeAt);
                    continue;
                }
            }
            batch.splice(batch.end(), PendingStops);
        }
        StopBatch(&batch);
        if (refill) {
            Refill(*LastKey);
        }
    }
}

} // namespace NYql::NTaskRunnerProxy
