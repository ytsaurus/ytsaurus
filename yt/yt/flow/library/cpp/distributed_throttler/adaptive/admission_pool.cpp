#include "admission_pool.h"

#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/actions/invoker.h>

#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/thread_affinity.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <library/cpp/int128/int128.h>

#include <util/datetime/uptime.h>

#include <cmath>
#include <deque>
#include <limits>

namespace NYT::NFlow::NDistributedThrottler {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

struct TInputAdmissionPool::TPendingRequest
{
    i64 Amount = 0;
    TPromise<void> Promise;
    std::atomic<bool> Claimed = false;
};

struct TInputAdmissionPool::TClientState
{
    std::string Id;
    std::string ClientId;
    std::string ComputationId;
    std::function<TQuotaClassId()> ClassProvider;
    std::function<TPriority()> PriorityProvider;
    IStatusErrorStatePtr ControlRpcErrorState;
    std::deque<std::shared_ptr<TPendingRequest>> Pending;
    ui128 QueueAmount = 0;
    i64 Admitted = 0;
    bool HadDemand = false;
    i64 UnmetImmediateDemand = 0;
    bool NeedsWholeToken = false;
    TDuration WaitStartedAt;
    TDuration QuotaWaitTime;
    TDuration LastSampleTime;
    double Weight = 1;
    TQuotaClassId ClassId = DefaultQuotaClassId;
    TOrder Order;
    bool Ready = false;

    void AccountAdmission(i64 amount)
    {
        HadDemand = true;
        // The controller starts a new progress window when the counter wraps.
        Admitted = (static_cast<ui64>(Admitted) + amount) & std::numeric_limits<i64>::max();
    }

    TQuotaClassId GetClassId() const
    {
        return ClassProvider ? ClassProvider() : DefaultQuotaClassId;
    }

    TPriority GetPriority() const
    {
        return PriorityProvider ? PriorityProvider() : 0;
    }
};

////////////////////////////////////////////////////////////////////////////////

bool TInputAdmissionPool::TRateGrant::IsUnlimitedAt(TDuration now) const
{
    return !Rate && now < Deadline;
}

double TInputAdmissionPool::TRateGrant::GetRefillRate() const
{
    return Rate.value_or(0);
}

////////////////////////////////////////////////////////////////////////////////

TInputAdmissionPool::TInputAdmissionPool(
    IInvokerPtr invoker,
    NLogging::TLogger logger,
    TClosure onFirstDemand,
    NProfiling::TProfiler profiler)
    : Invoker_(std::move(invoker))
    , Logger(std::move(logger))
    , ClassProfiler_(profiler.WithPrefix("/quota_class"))
    , DefaultGranted_(ClassProfiler_.WithRequiredTag("quota_class", DefaultQuotaClassId).Counter("/granted"))
    , OnFirstDemand_(std::move(onFirstDemand))
{ }

TInputAdmissionPool::~TInputAdmissionPool()
{
    TDelayedExecutor::CancelAndClear(QuotaAvailableCookie_);
    for (const auto& [_, client] : Clients_) {
        for (const auto& request : client->Pending) {
            request->Promise.TrySet(TError("Admission pool destroyed"));
        }
    }
}

TInputAdmissionPool::TClientStatePtr TInputAdmissionPool::RegisterClient(
    std::string clientId,
    std::function<TQuotaClassId()> classProvider,
    std::function<TPriority()> priorityProvider,
    std::string computationId,
    IStatusErrorStatePtr controlRpcErrorState)
{
    auto state = std::make_shared<TClientState>();
    state->Id = ToString(NextClientId_.fetch_add(1));
    state->ClientId = std::move(clientId);
    state->ComputationId = std::move(computationId);
    state->ClassProvider = std::move(classProvider);
    state->PriorityProvider = std::move(priorityProvider);
    state->ControlRpcErrorState = std::move(controlRpcErrorState);
    Invoker_->Invoke(BIND([this, this_ = MakeStrong(this), state] {
        if (state->ControlRpcErrorState && !ControlRpcError_.IsOK()) {
            state->ControlRpcErrorState->SetError(ControlRpcError_);
        }
        EmplaceOrCrash(Clients_, state->Id, state);
    }));
    return state;
}

void TInputAdmissionPool::UnregisterClient(const TClientStatePtr& client)
{
    Invoker_->Invoke(BIND(&TInputAdmissionPool::RemoveClient, MakeStrong(this), client));
}

TFuture<void> TInputAdmissionPool::Throttle(const TClientStatePtr& client, i64 amount)
{
    if (amount < 0) {
        return MakeFuture(TError("Admission amount must be non-negative"));
    }
    if (amount == 0) {
        return OKFuture;
    }
    auto request = std::make_shared<TPendingRequest>();
    request->Amount = amount;
    request->Promise = NewPromise<void>();
    request->Promise.OnCanceled(BIND([
        request = std::weak_ptr(request),
        client = std::weak_ptr(client),
        pool = MakeWeak(this)
    ] (const TError& error) {
        if (auto pending = request.lock(); pending && !pending->Claimed.exchange(true)) {
            pending->Promise.TrySet(error);
        }
        if (auto locked = pool.Lock()) {
            locked->Invoker_->Invoke(BIND([locked, client] {
                if (auto state = client.lock(); state && !locked->Failure_.IsSet() && locked->Clients_.contains(state->Id)) {
                    locked->RefreshHead(state);
                }
                locked->Drain();
            }));
        }
    }));
    auto guard = Guard(AdmissionLock_);
    ++PendingRequestCount_;
    client->QueueAmount += amount;
    NotifyFirstDemand(std::move(guard));
    Invoker_->Invoke(BIND(&TInputAdmissionPool::Enqueue, MakeStrong(this), client, request));
    return request->Promise.ToFuture();
}

void TInputAdmissionPool::NotifyFirstDemand(TGuard<TSpinLock> guard)
{
    auto callback = std::exchange(OnFirstDemand_, {});
    guard.Release();
    if (callback) {
        Invoker_->Invoke(std::move(callback));
    }
}

bool TInputAdmissionPool::TryAcquire(const TClientStatePtr& client, i64 amount)
{
    return TryAcquireImpl(client, amount, /*allowOverdraft*/ true) == amount;
}

i64 TInputAdmissionPool::TryAcquireAvailable(const TClientStatePtr& client, i64 amount)
{
    return TryAcquireImpl(client, amount, /*allowOverdraft*/ false);
}

i64 TInputAdmissionPool::TryAcquireImpl(const TClientStatePtr& client, i64 amount, bool allowOverdraft)
{
    THROW_ERROR_EXCEPTION_IF(amount < 0, "Admission amount must be non-negative");
    if (amount == 0) {
        return 0;
    }
    auto classId = client->GetClassId();
    auto guard = Guard(AdmissionLock_);
    auto now = Uptime();
    UpdateAvailableLocked(now);
    i64 acquired = 0;
    if (PendingRequestCount_ == 0 && !Failure_.IsSet()) {
        if (Grant_.IsUnlimitedAt(now)) {
            acquired = amount;
        } else if (Available_ > 0) {
            acquired = allowOverdraft || Available_ >= amount ? amount : static_cast<i64>(Available_);
            Available_ -= acquired;
        }
    }
    AccountAdmissionLocked(client, classId, acquired);
    client->UnmetImmediateDemand += std::min(amount - acquired, std::numeric_limits<i64>::max() - client->UnmetImmediateDemand);
    client->NeedsWholeToken |= !allowOverdraft;
    NotifyFirstDemand(std::move(guard));
    return acquired;
}

void TInputAdmissionPool::Acquire(const TClientStatePtr& client, i64 amount)
{
    THROW_ERROR_EXCEPTION_IF(amount < 0, "Admission amount must be non-negative");
    if (amount == 0) {
        return;
    }
    auto classId = client->GetClassId();
    auto guard = Guard(AdmissionLock_);
    auto now = Uptime();
    UpdateAvailableLocked(now);
    if (!Grant_.IsUnlimitedAt(now)) {
        Available_ -= amount;
    }
    AccountAdmissionLocked(client, classId, amount);
    NotifyFirstDemand(std::move(guard));
}

void TInputAdmissionPool::Release(i64 amount)
{
    THROW_ERROR_EXCEPTION_IF(amount < 0, "Admission amount must be non-negative");
    if (amount == 0) {
        return;
    }
    auto guard = Guard(AdmissionLock_);
    auto now = Uptime();
    UpdateAvailableLocked(now);
    auto capacity = now < Grant_.Deadline ? GetBucketCapacityLocked() : 0.0L;
    Available_ = std::min(capacity, Available_ + amount);
    if (PendingRequestCount_ > 0 && now < Grant_.Deadline && Grant_.GetRefillRate() > 0) {
        guard.Release();
        Invoker_->Invoke(BIND([this, this_ = MakeStrong(this)] {
            TDelayedExecutor::CancelAndClear(QuotaAvailableCookie_);
            Drain();
        }));
    }
}

bool TInputAdmissionPool::IsOverdraft() const
{
    auto guard = Guard(AdmissionLock_);
    auto now = Uptime();
    UpdateAvailableLocked(now);
    return !Grant_.IsUnlimitedAt(now) && Available_ <= 0;
}

i64 TInputAdmissionPool::GetAvailable() const
{
    auto guard = Guard(AdmissionLock_);
    auto now = Uptime();
    UpdateAvailableLocked(now);
    if (Grant_.IsUnlimitedAt(now) || Available_ >= std::numeric_limits<i64>::max()) {
        return std::numeric_limits<i64>::max();
    }
    if (Available_ <= std::numeric_limits<i64>::min()) {
        return std::numeric_limits<i64>::min();
    }
    return static_cast<i64>(Available_);
}

double TInputAdmissionPool::GetAllocatedRate() const
{
    auto guard = Guard(AdmissionLock_);
    return !Failure_.IsSet() && Uptime() < Grant_.Deadline ? Grant_.GetRefillRate() : 0;
}

TDuration TInputAdmissionPool::GetEstimatedOverdraftDuration(const TClientStatePtr& client) const
{
    auto guard = Guard(AdmissionLock_);
    auto now = Uptime();
    if (now >= Grant_.Deadline || Grant_.Rate == 0) {
        return TDuration::Max();
    }
    if (!Grant_.Rate) {
        return TDuration::Zero();
    }
    auto queued = std::ldexp(static_cast<long double>(GetHigh(client->QueueAmount)), 64) + GetLow(client->QueueAmount);
    auto micros = queued * TDuration::Seconds(1).MicroSeconds() / *Grant_.Rate;
    if (micros >= TDuration::Max().MicroSeconds()) {
        return TDuration::Max();
    }
    return TDuration::MicroSeconds(static_cast<ui64>(micros));
}

i64 TInputAdmissionPool::GetQueueTotalAmount(const TClientStatePtr& client) const
{
    auto guard = Guard(AdmissionLock_);
    return static_cast<i64>(std::min<ui128>(client->QueueAmount, std::numeric_limits<i64>::max()));
}

bool TInputAdmissionPool::ApplyRate(
    TDuration deadline,
    std::optional<double> rate,
    const THashMap<TQuotaClassId, double>& classWeights,
    const THashMap<std::string, double>& clientWeights)
{
    YT_ASSERT_INVOKER_AFFINITY(Invoker_);

    auto now = Uptime();
    if (Failure_.IsSet() || now >= deadline) {
        return false;
    }
    THROW_ERROR_EXCEPTION_IF(rate && (!std::isfinite(*rate) || *rate < 0),
        "Invalid adaptive rate %v",
        rate);
    for (const auto& [classId, weight] : classWeights) {
        THROW_ERROR_EXCEPTION_IF(!std::isfinite(weight) || weight <= 0,
            "Invalid weight %v for throttler class %Qv",
            weight,
            classId);
    }
    for (const auto& [clientId, weight] : clientWeights) {
        THROW_ERROR_EXCEPTION_IF(!std::isfinite(weight) || weight <= 0,
            "Invalid adaptive weight %v for client %Qv",
            weight,
            clientId);
    }
    for (const auto& [id, _] : classWeights) {
        Classes_.try_emplace(id);
    }
    SetGrant({rate, deadline}, BucketPeriod_);
    ClassScheduler_.Reconfigure(classWeights);
    for (const auto& [id, client] : Clients_) {
        client->Weight = GetOrDefault(clientWeights, id, 1.0);
        RefreshHead(client);
    }
    // RefreshHead has moved every pending request out of retired classes.
    for (auto it = Classes_.begin(); it != Classes_.end();) {
        if (ClassScheduler_.IsRetired(it->first)) {
            ClassScheduler_.RemoveRetiredClass(it->first);
            Classes_.erase(it++);
        } else {
            ++it;
        }
    }
    Drain();
    return true;
}

void TInputAdmissionPool::Reconfigure(TDynamicThrottlerSpecPtr spec)
{
    Invoker_->Invoke(BIND([this, this_ = MakeStrong(this), spec = std::move(spec)] {
        THashMap<TQuotaClassId, NProfiling::TCounter> counters;
        for (const auto& [id, _] : spec->Classes) {
            auto* counter = GrantedByClass_.FindPtr(id.Underlying());
            counters.emplace(id.Underlying(), counter ? *counter : ClassProfiler_.WithRequiredTag("quota_class", id.Underlying()).Counter("/granted"));
        }
        {
            auto guard = Guard(AdmissionLock_);
            GrantedByClass_.swap(counters);
        }
        Limit_ = spec->GetEffectiveLimit();
        SetGrant(Grant_, spec->Adaptive->LocalBucketPeriod);
        Drain();
    }));
}

TFuture<void> TInputAdmissionPool::GetFailureFuture() const
{
    return Failure_.ToFuture();
}

void TInputAdmissionPool::SetError(TError error)
{
    YT_VERIFY(!error.IsOK());
    if (!Failure_.TrySet(error)) {
        return;
    }
    Invoker_->Invoke(BIND([this, this_ = MakeStrong(this), error = std::move(error)] {
        SetControlRpcError({});
        TDelayedExecutor::CancelAndClear(QuotaAvailableCookie_);
        for (const auto& [_, client] : Clients_) {
            for (const auto& request : client->Pending) {
                AccountDequeue(client, request->Amount);
                request->Promise.TrySet(error);
            }
            client->Pending.clear();
        }
    }));
}

void TInputAdmissionPool::SetControlRpcError(TError error)
{
    YT_ASSERT_INVOKER_AFFINITY(Invoker_);
    if (Failure_.IsSet()) {
        error = {};
    }
    if (ControlRpcError_.IsOK() && error.IsOK()) {
        return;
    }
    ControlRpcError_ = std::move(error);
    for (const auto& [_, client] : Clients_) {
        if (client->ControlRpcErrorState) {
            client->ControlRpcErrorState->SetError(ControlRpcError_);
        }
    }
}

std::vector<TPartitionSample> TInputAdmissionPool::SampleProgress()
{
    YT_ASSERT_INVOKER_AFFINITY(Invoker_);

    std::vector<TPartitionSample> samples;
    samples.reserve(Clients_.size());
    for (const auto& [id, client] : Clients_) {
        RefreshHead(client);
        auto guard = Guard(AdmissionLock_);
        auto now = Uptime();
        auto waitTime = std::exchange(client->QuotaWaitTime, {});
        if (client->WaitStartedAt) {
            waitTime += now - std::exchange(client->WaitStartedAt, now);
        }
        auto previousSampleTime = std::exchange(client->LastSampleTime, now);
        auto admitted = client->Admitted;
        bool active = std::exchange(client->HadDemand, false) || client->QueueAmount > 0;
        // Short waits behind a colocated client do not exhaust the partition's demand headroom.
        bool quotaLimited = previousSampleTime ? waitTime > (now - previousSampleTime) / 5 : client->Ready;
        auto unmetImmediateDemand = std::exchange(client->UnmetImmediateDemand, 0);
        bool needsWholeToken = std::exchange(client->NeedsWholeToken, false);
        guard.Release();
        samples.push_back({
            .ClientId = id,
            .ComputationId = client->ComputationId,
            .ClassId = client->GetClassId(),
            .Priority = client->GetPriority(),
            .Admitted = admitted,
            .Active = active,
            .QuotaLimited = quotaLimited,
            .NeedsWholeToken = needsWholeToken,
            .UnmetImmediateDemand = unmetImmediateDemand,
        });
    }
    return samples;
}

void TInputAdmissionPool::AccountAdmissionLocked(const TClientStatePtr& client, const TQuotaClassId& classId, i64 amount)
{
    YT_ASSERT_SPINLOCK_AFFINITY(AdmissionLock_);

    client->AccountAdmission(amount);
    if (amount > 0) {
        GetOrDefaultReference(GrantedByClass_, classId, DefaultGranted_).Increment(amount);
    }
}

void TInputAdmissionPool::AccountDequeue(const TClientStatePtr& client, i64 amount)
{
    auto guard = Guard(AdmissionLock_);
    AccountDequeueLocked(client, amount);
}

void TInputAdmissionPool::AccountDequeueLocked(const TClientStatePtr& client, i64 amount)
{
    YT_ASSERT_SPINLOCK_AFFINITY(AdmissionLock_);

    client->QueueAmount -= amount;
    --PendingRequestCount_;
}

void TInputAdmissionPool::RefreshHead(const TClientStatePtr& client)
{
    auto oldClassId = client->ClassId;
    bool wasReady = std::exchange(client->Ready, false);
    if (wasReady) {
        GetOrCrash(Classes_, oldClassId).Ready.erase(client->Order);
    }
    while (!client->Pending.empty() && client->Pending.front()->Promise.IsSet()) {
        AccountDequeue(client, client->Pending.front()->Amount);
        client->Pending.pop_front();
        wasReady = false;
    }
    auto classId = client->GetClassId();
    if (!ClassScheduler_.IsAccepting(classId)) {
        classId = DefaultQuotaClassId;
    }
    if (client->ClassId != classId) {
        client->ClassId = classId;
        client->Order.first = 0;
    }
    if (!client->Pending.empty()) {
        auto& state = Classes_[classId];
        client->Order.first = std::max(client->Order.first, state.VirtualTime);
        if (!wasReady) {
            client->Order.second = NextSequence_++;
        }
        EmplaceOrCrash(state.Ready, client->Order, client);
        client->Ready = true;
    } else if (client->WaitStartedAt) {
        client->QuotaWaitTime += Uptime() - std::exchange(client->WaitStartedAt, {});
    }
    RefreshClass(oldClassId);
    if (oldClassId != classId) {
        RefreshClass(classId);
    }
}

void TInputAdmissionPool::RefreshClass(const TQuotaClassId& classId)
{
    auto it = Classes_.find(classId);
    if (it == Classes_.end() || it->second.Ready.empty()) {
        ClassScheduler_.Deactivate(classId);
    } else {
        ClassScheduler_.Activate(classId, it->second.Ready.begin()->first.second);
    }
}

void TInputAdmissionPool::Enqueue(const TClientStatePtr& client, const std::shared_ptr<TPendingRequest>& request)
{
    if (Failure_.IsSet()) {
        AccountDequeue(client, request->Amount);
        request->Promise.TrySet(Failure_.GetOrCrash());
        return;
    }
    client->Pending.push_back(request);
    if (client->Pending.size() == 1) {
        RefreshHead(client);
    }
    Drain();
    if (client->Ready && !client->WaitStartedAt) {
        client->WaitStartedAt = Uptime();
    }
}

void TInputAdmissionPool::RemoveClient(const TClientStatePtr& client)
{
    Clients_.erase(client->Id);
    for (const auto& request : client->Pending) {
        AccountDequeue(client, request->Amount);
        request->Promise.TrySet(TError("Admission client destroyed").With("client_id", client->ClientId));
    }
    client->Pending.clear();
    if (client->Ready) {
        GetOrCrash(Classes_, client->ClassId).Ready.erase(client->Order);
        client->Ready = false;
        RefreshClass(client->ClassId);
    }
    Drain();
}

void TInputAdmissionPool::SetGrant(TRateGrant grant, TDuration bucketPeriod)
{
    auto guard = Guard(AdmissionLock_);
    auto now = Uptime();
    UpdateAvailableLocked(now);
    // A delayed unlimited reply must not revoke a local limit.
    if (Limit_) {
        grant.Rate = std::min(grant.GetRefillRate(), *Limit_);
    }
    if (!grant.Rate) {
        Available_ = 0;
    }
    Grant_ = grant;
    BucketPeriod_ = bucketPeriod;
    Available_ = std::min(Available_, GetBucketCapacityLocked());
    guard.Release();
    TDelayedExecutor::CancelAndClear(QuotaAvailableCookie_);
    YT_TLOG_DEBUG("Input admission rate applied")
        .With("Rate", grant.Rate)
        .With("MonotonicTimeUs", now.MicroSeconds())
        .With("DeadlineUs", grant.Deadline.MicroSeconds());
}

long double TInputAdmissionPool::GetBucketCapacityLocked() const
{
    YT_ASSERT_SPINLOCK_AFFINITY(AdmissionLock_);

    return Grant_.GetRefillRate() * static_cast<long double>(BucketPeriod_.SecondsFloat());
}

void TInputAdmissionPool::UpdateAvailableLocked(TDuration now) const
{
    YT_ASSERT_SPINLOCK_AFFINITY(AdmissionLock_);

    auto end = std::min(now, Grant_.Deadline);
    auto refillRate = Grant_.GetRefillRate();
    if (refillRate > 0 && end > LastUpdated_) {
        Available_ = std::min(
            Available_ + refillRate * static_cast<long double>((end - LastUpdated_).SecondsFloat()),
            GetBucketCapacityLocked());
    }
    if (now >= Grant_.Deadline) {
        Available_ = std::min(Available_, 0.0L);
    }
    LastUpdated_ = now;
}

void TInputAdmissionPool::OnQuotaAvailable(bool aborted)
{
    // A previously dispatched wakeup can arrive after the grant changed.
    TDelayedExecutor::CancelAndClear(QuotaAvailableCookie_);
    if (aborted) {
        SetError(TError("Admission timer aborted"));
        return;
    }
    Drain();
}

void TInputAdmissionPool::Drain()
{
    while (!Failure_.IsSet() && (!Grant_.Rate || *Grant_.Rate > 0)) {
        auto classId = ClassScheduler_.SelectClass();
        if (!classId) {
            return;
        }
        auto guard = Guard(AdmissionLock_);
        auto now = Uptime();
        UpdateAvailableLocked(now);
        if (now >= Grant_.Deadline) {
            guard.Release();
            SetGrant({}, BucketPeriod_);
            return;
        }
        if (Grant_.Rate && Available_ <= 0) {
            if (QuotaAvailableCookie_) {
                return;
            }
            auto delay = Grant_.Deadline - now;
            auto secondsToQuota = -Available_ / *Grant_.Rate;
            if (secondsToQuota < delay.SecondsFloat()) {
                delay = TDuration::Seconds(static_cast<double>(secondsToQuota));
            }
            guard.Release();
            QuotaAvailableCookie_ = TDelayedExecutor::Submit(
                BIND(&TInputAdmissionPool::OnQuotaAvailable, MakeWeak(this)),
                std::max(TDuration::MilliSeconds(1), delay),
                Invoker_);
            return;
        }

        auto& state = GetOrCrash(Classes_, *classId);
        auto client = state.Ready.begin()->second;
        state.Ready.erase(state.Ready.begin());
        client->Ready = false;
        auto request = client->Pending.front();
        client->Pending.pop_front();
        AccountDequeueLocked(client, request->Amount);
        if (request->Claimed.exchange(true)) {
            guard.Release();
            RefreshHead(client);
            continue;
        }
        state.VirtualTime = client->Order.first;
        client->Order.first += request->Amount / client->Weight;
        ClassScheduler_.Charge(*classId, request->Amount, ClassScheduler_.GetWeight(*classId));
        if (Grant_.Rate) {
            Available_ -= request->Amount;
        }
        AccountAdmissionLocked(client, *classId, request->Amount);
        guard.Release();
        RefreshHead(client);
        request->Promise.TrySet();
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NDistributedThrottler
