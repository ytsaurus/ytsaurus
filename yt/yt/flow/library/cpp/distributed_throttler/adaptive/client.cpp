#include "worker.h"

#include <yt/yt/flow/library/cpp/distributed_throttler/local_throttler.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

namespace NYT::NFlow::NDistributedThrottler {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

class TAdaptiveThrottlerWorker::TJobClient
    : public IThroughputThrottler
{
public:
    TJobClient(TAdaptiveThrottlerWorkerPtr worker, TInputAdmissionPool::TClientStatePtr state)
        : Worker_(std::move(worker))
        , State_(std::move(state))
    { }

    ~TJobClient() override
    {
        Worker_->AdmissionPool_->UnregisterClient(State_);
    }

    TFuture<void> Throttle(i64 amount) override
    {
        return Worker_->AdmissionPool_->Throttle(State_, amount);
    }

    bool TryAcquire(i64 amount) override
    {
        return Worker_->AdmissionPool_->TryAcquire(State_, amount);
    }

    i64 TryAcquireAvailable(i64 amount) override
    {
        return Worker_->AdmissionPool_->TryAcquireAvailable(State_, amount);
    }

    void Acquire(i64 amount) override
    {
        Worker_->AdmissionPool_->Acquire(State_, amount);
    }

    void Release(i64 amount) override
    {
        Worker_->AdmissionPool_->Release(amount);
    }

    bool IsOverdraft() override
    {
        return Worker_->AdmissionPool_->IsOverdraft();
    }

    i64 GetQueueTotalAmount() const override
    {
        return Worker_->AdmissionPool_->GetQueueTotalAmount(State_);
    }

    TDuration GetEstimatedOverdraftDuration() const override
    {
        return Worker_->AdmissionPool_->GetEstimatedOverdraftDuration(State_);
    }

    i64 GetAvailable() const override
    {
        return Worker_->AdmissionPool_->GetAvailable();
    }

private:
    const TAdaptiveThrottlerWorkerPtr Worker_;
    const TInputAdmissionPool::TClientStatePtr State_;
};

////////////////////////////////////////////////////////////////////////////////

IThroughputThrottlerPtr TAdaptiveThrottlerWorker::CreateClient(
    std::string clientId,
    std::function<TQuotaClassId()> classProvider,
    std::function<TPriority()> priorityProvider,
    NProfiling::TProfiler profiler,
    std::string computationId,
    IStatusErrorStatePtr controlRpcErrorState)
{
    auto state = AdmissionPool_->RegisterClient(
        std::move(clientId),
        std::move(classProvider),
        std::move(priorityProvider),
        std::move(computationId),
        std::move(controlRpcErrorState));
    auto client = New<TJobClient>(MakeStrong(this), std::move(state));
    profiler.WithMemOnly().AddFuncGauge("/queue_size", client, [client = client.Get()] {
        return client->GetQueueTotalAmount();
    });
    return CreateLocalThrottler(
        std::move(client),
        AdmissionPool_->GetFailureFuture(),
        std::move(profiler));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NDistributedThrottler
