#include "job_registry.h"

#include <yt/yt/core/concurrency/bounded_concurrency_invoker.h>
#include <yt/yt/core/concurrency/serialized_invoker.h>

namespace NYT::NFlow::NCompanionServer {

////////////////////////////////////////////////////////////////////////////////

TJobRegistry::TJobRegistry(IInvokerPtr invoker)
    : Invoker_(std::move(invoker))
{ }

void TJobRegistry::PutJob(TJobPtr job, bool allowReconfigure)
{
    const auto& jobId = job->GetJobId();
    while (true) {
        TJobPtr current;
        if (allowReconfigure) {
            auto guard = Guard(Lock_);
            current = FindActiveJob(jobId, guard);
        }

        // Compare specs outside the registry lock. Retry if the entry changed
        // while we were comparing them.
        bool reuseJob = current && current->CanReconfigure(*job);
        auto guard = Guard(Lock_);
        if (allowReconfigure && current != FindActiveJob(jobId, guard)) {
            continue;
        }

        auto& entry = Jobs_[jobId];
        if (reuseJob) {
            // Acquired leases already hold the spec their batches will use.
            entry.Job->DynamicSpec_.Swap(job->DynamicSpec_);
        } else {
            if (!entry.JobInvoker) {
                // The bounded invoker keeps one batch in flight across fiber suspensions.
                // It exposes its underlying invoker to callbacks, so the function can
                // schedule work on the same serialized invoker and wait for it.
                entry.JobInvoker = NConcurrency::CreateBoundedConcurrencyInvoker(
                    NConcurrency::CreateSerializedInvoker(Invoker_),
                    /*maxConcurrentInvocations*/ 1);
            }
            // The retired job runs user destructors after the registry unlocks.
            entry.Job.Swap(job);
        }
        entry.RemovalPending = false;
        return;
    }
}

TJobPtr TJobRegistry::FindActiveJob(const TJobId& jobId, const TGuard<TSpinLock>& /*guard*/) const
{
    YT_ASSERT_SPINLOCK_AFFINITY(Lock_);
    auto it = Jobs_.find(jobId);
    return it != Jobs_.end() && !it->second.RemovalPending ? it->second.Job : nullptr;
}

void TJobRegistry::RemoveJob(const TJobId& jobId)
{
    // Declared before the guard so the removed job destructs after unlock.
    TJobPtr removed;
    auto guard = Guard(Lock_);
    auto it = Jobs_.find(jobId);
    if (it == Jobs_.end()) {
        return;
    }
    if (it->second.ActiveRequestCount > 0) {
        // In-flight batches (e.g. a timed-out RPC racing job teardown) must
        // keep their entry and serializing invoker; the last ReleaseJob
        // erases the entry.
        it->second.RemovalPending = true;
        return;
    }
    removed = std::move(it->second.Job);
    Jobs_.erase(it);
}

std::optional<TJobRegistry::TJobExecution> TJobRegistry::AcquireJob(const TJobId& jobId)
{
    auto guard = Guard(Lock_);
    auto it = Jobs_.find(jobId);
    if (it == Jobs_.end() || it->second.RemovalPending) {
        return std::nullopt;
    }
    ++it->second.ActiveRequestCount;
    return TJobExecution{
        .Job = it->second.Job,
        .Invoker = it->second.JobInvoker,
        .DynamicSpec = it->second.Job->DynamicSpec_,
    };
}

void TJobRegistry::ReleaseJob(const TJobId& jobId)
{
    // Declared before the guard so the removed job destructs after unlock.
    TJobPtr removed;
    auto guard = Guard(Lock_);
    auto it = Jobs_.find(jobId);
    YT_VERIFY(it != Jobs_.end());
    YT_VERIFY(it->second.ActiveRequestCount > 0);
    --it->second.ActiveRequestCount;
    if (it->second.RemovalPending && it->second.ActiveRequestCount == 0) {
        removed = std::move(it->second.Job);
        Jobs_.erase(it);
    }
}

std::vector<TJobId> TJobRegistry::ListJobIds()
{
    auto guard = Guard(Lock_);
    return GetKeys(Jobs_);
}

int TJobRegistry::GetJobCount()
{
    auto guard = Guard(Lock_);
    return std::ssize(Jobs_);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
