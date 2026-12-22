#include "controller.h"

#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/core/actions/bind.h>

#include <yt/yt/core/concurrency/delayed_executor.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <util/generic/hash_set.h>

#include <algorithm>
#include <iterator>
#include <limits>

namespace NYT::NFlow::NDistributedThrottler {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

TAdaptiveThrottlerController::TAdaptiveThrottlerController(
    IInvokerPtr invoker,
    NProfiling::TProfiler profiler,
    std::function<TDuration()> clock)
    : Invoker_(std::move(invoker))
    , Profiler_(std::move(profiler))
    , Clock_(std::move(clock))
{ }

TAdaptiveThrottlerController::~TAdaptiveThrottlerController() = default;

TAdaptiveThrottlerController::TWorker::~TWorker()
{
    TDelayedExecutor::Cancel(ExpirationCookie);
}

void TAdaptiveThrottlerController::Reconfigure(const THashMap<TThrottlerId, TDynamicThrottlerSpecPtr>& specs)
{
    std::lock_guard guard(Mutex_);
    for (auto it = Throttlers_.begin(); it != Throttlers_.end();) {
        if (!specs.contains(it->first)) {
            Throttlers_.erase(it++);
        } else {
            ++it;
        }
    }
    for (const auto& [id, spec] : specs) {
        auto [it, inserted] = Throttlers_.try_emplace(id);
        auto& throttler = it->second;
        if (inserted) {
            throttler.LimitGauge = Profiler_.WithRequiredTag("throttler_id", id).Gauge("/limit");
        }
        throttler.Spec = spec;
        throttler.LimitGauge.Update(spec->GetEffectiveLimit().value_or(-1));
    }
}

TAdaptiveThrottlerController::TWorker* TAdaptiveThrottlerController::FindLiveWorker(
    TThrottler* throttler,
    const std::string& workerId)
{
    auto it = throttler->Workers.find(workerId);
    if (it == throttler->Workers.end()) {
        return nullptr;
    }
    // The expiration callback may still be queued on the invoker.
    if (Uptime() >= it->second.Deadline) {
        throttler->Workers.erase(it);
        return nullptr;
    }
    return &it->second;
}

TErrorOr<std::string> TAdaptiveThrottlerController::Handshake(
    const TThrottlerId& throttlerId,
    const std::string& workerId)
{
    if (workerId.empty()) {
        return TError("Missing adaptive worker id");
    }
    std::lock_guard guard(Mutex_);
    auto it = Throttlers_.find(throttlerId);
    if (it == Throttlers_.end()) {
        return TError(NFlow::EErrorCode::ThrottlerConfigurationMismatch,
            "Adaptive throttler %Qv is not configured",
            throttlerId);
    }

    auto& throttler = it->second;
    if (auto* worker = FindLiveWorker(&throttler, workerId)) {
        return worker->SessionId;
    }
    auto& worker = throttler.Workers[workerId];
    auto leaseTimeout = throttler.Spec->Adaptive->RateLeaseTimeout;
    worker.SessionId = ToString(TGuid::Create());
    worker.Deadline = Uptime() + leaseTimeout;
    ScheduleExpiration(throttlerId, workerId, &worker, leaseTimeout);
    return worker.SessionId;
}

TErrorOr<TRateExchangeResponse> TAdaptiveThrottlerController::Request(TRateExchangeRequest request)
{
    if (request.WorkerId.empty() || request.Sequence == 0) {
        return TError("Invalid rate exchange identity");
    }
    THashSet<std::string> reportedIds;
    for (const auto& sample : request.Samples) {
        if (sample.ClientId.empty() || sample.Admitted < 0 || sample.UnmetImmediateDemand < 0 || !reportedIds.insert(sample.ClientId).second) {
            return TError("Invalid or duplicate adaptive partition sample");
        }
    }

    std::lock_guard guard(Mutex_);
    auto it = Throttlers_.find(request.ThrottlerId);
    if (it == Throttlers_.end()) {
        return TError(NFlow::EErrorCode::ThrottlerConfigurationMismatch,
            "Adaptive throttler %Qv is not configured",
            request.ThrottlerId);
    }

    auto& throttler = it->second;
    const auto& spec = *throttler.Spec;
    auto* existing = FindLiveWorker(&throttler, request.WorkerId);
    if (!existing || existing->SessionId != request.SessionId) {
        return TRateExchangeResponse{.HandshakeRequired = true};
    }
    auto& worker = *existing;
    if (request.Sequence <= worker.Sequence) {
        return worker.Reply;
    }

    auto leaseTimeout = spec.Adaptive->RateLeaseTimeout;
    auto deadline = Uptime() + leaseTimeout;
    if (deadline < worker.Deadline) {
        ScheduleExpiration(request.ThrottlerId, request.WorkerId, &worker, leaseTimeout);
    }
    worker.Deadline = deadline;
    worker.Sequence = request.Sequence;
    auto limit = spec.GetEffectiveLimit();
    if (!limit || request.Samples.empty()) {
        worker.Partitions.clear();
        worker.Reply = {.LeaseTimeout = leaseTimeout};
        if (!limit) {
            worker.Reply.Rate.reset();
            // Keep the configured classes for worker-side admission accounting.
            worker.Reply.ClassWeights = spec.BuildClassWeights();
        }
        return worker.Reply;
    }
    for (auto it = worker.Partitions.begin(); it != worker.Partitions.end();) {
        if (reportedIds.contains(it->first)) {
            ++it;
        } else {
            worker.Partitions.erase(it++);
        }
    }
    auto now = Clock_();
    for (auto& sample : request.Samples) {
        auto& partition = worker.Partitions[sample.ClientId];
        partition.Update(std::move(sample), now);
    }

    TRateExchangeResponse reply;
    reply.LeaseTimeout = leaseTimeout;
    long double available = *limit;
    std::vector<const TPartitionProgress*> partitions;
    for (const auto& [_, partition] : worker.Partitions) {
        partitions.push_back(&partition);
    }
    for (auto& [_, other] : throttler.Workers) {
        if (&other == &worker) {
            continue;
        }
        available -= other.Reply.Rate.value_or(0);
        for (auto& [id, partition] : other.Partitions) {
            partition.ExpireObservations(now);
            partitions.push_back(&partition);
        }
    }

    const auto classWeights = spec.BuildClassWeights();
    const auto rates = AllocatePartitionRates(spec, classWeights, partitions);
    double targetRate = 0;
    THashMap<TQuotaClassId, int> clientCounts;
    for (ssize_t partitionIndex = 0; partitionIndex < std::ssize(worker.Partitions); ++partitionIndex) {
        const auto* partition = partitions[partitionIndex];
        const auto& sample = partition->GetSample();
        if (rates[partitionIndex] <= 0) {
            continue;
        }
        const auto& classId = classWeights.contains(sample.ClassId) ? sample.ClassId : DefaultQuotaClassId;
        reply.ClassWeights[classId] += rates[partitionIndex];
        ++clientCounts[classId];
        targetRate += rates[partitionIndex];
        reply.ClientWeights[sample.ClientId] = rates[partitionIndex];
    }
    for (auto& [id, weight] : reply.ClientWeights) {
        const auto& classId = worker.Partitions.at(id).GetSample().ClassId;
        const auto& resolved = classWeights.contains(classId) ? classId : DefaultQuotaClassId;
        // Keep the average local weight at one when absolute rates change.
        weight = weight / reply.ClassWeights.at(resolved) * clientCounts.at(resolved);
    }
    const auto base = GetOrDefault(reply.ClassWeights, DefaultQuotaClassId, targetRate);
    for (auto& [_, weight] : reply.ClassWeights) {
        weight = std::clamp(weight / base, std::numeric_limits<double>::min(), std::numeric_limits<double>::max());
    }
    reply.Rate = std::clamp(static_cast<double>(available), 0.0, targetRate);
    worker.Reply = std::move(reply);
    return worker.Reply;
}

void TAdaptiveThrottlerController::ScheduleExpiration(
    const TThrottlerId& throttlerId,
    const std::string& workerId,
    TWorker* worker,
    TDuration delay)
{
    TDelayedExecutor::Cancel(worker->ExpirationCookie);
    worker->ExpirationCookie = TDelayedExecutor::Submit(
        BIND_NO_PROPAGATE(&TAdaptiveThrottlerController::OnLeaseExpired, MakeWeak(this), throttlerId, workerId, worker->SessionId),
        delay,
        Invoker_);
}

void TAdaptiveThrottlerController::OnLeaseExpired(
    const TThrottlerId& throttlerId,
    const std::string& workerId,
    const std::string& sessionId)
{
    std::lock_guard guard(Mutex_);
    auto throttlerIt = Throttlers_.find(throttlerId);
    if (throttlerIt == Throttlers_.end()) {
        return;
    }
    auto& workers = throttlerIt->second.Workers;
    auto it = workers.find(workerId);
    if (it == workers.end() || it->second.SessionId != sessionId) {
        return;
    }
    auto& worker = it->second;
    auto now = Uptime();
    if (now < worker.Deadline) {
        // A heartbeat may have extended the grant since this callback was scheduled.
        ScheduleExpiration(throttlerId, workerId, &worker, worker.Deadline - now);
    } else {
        workers.erase(it);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NDistributedThrottler
