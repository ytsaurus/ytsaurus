#pragma once

#include "admission_pool.h"

#include <yt/yt/flow/library/cpp/status_profiler/public.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/rpc/public.h>

#include <yt/yt/library/profiling/sensor.h>

#include <library/cpp/yt/system/atomic_object.h>

namespace NYT::NFlow::NDistributedThrottler {

////////////////////////////////////////////////////////////////////////////////

//! Owns local admission and sends heartbeats for one throttler on one worker.
class TAdaptiveThrottlerWorker
    : public TRefCounted
{
public:
    TAdaptiveThrottlerWorker(
        TThrottlerId id,
        NRpc::IChannelPtr controllerChannel,
        IInvokerPtr serializedInvoker,
        const TDynamicThrottlerSpecPtr& spec,
        NProfiling::TProfiler profiler);
    ~TAdaptiveThrottlerWorker() override;

    NConcurrency::IThroughputThrottlerPtr CreateClient(
        std::string clientId,
        std::function<TQuotaClassId()> classProvider,
        std::function<TPriority()> priorityProvider,
        NProfiling::TProfiler profiler,
        std::string computationId,
        IStatusErrorStatePtr controlRpcErrorState);

    void UpdateConfig(const TDynamicThrottlerSpecPtr& spec);
    void Stop(TError error);
    bool IsStopped() const;

private:
    class TJobClient;

    struct TRpcSettings
    {
        TDuration Timeout;
        NRpc::IChannelPtr Channel;
    };

    const TThrottlerId Id_;
    const std::string ParticipantId_;
    const NRpc::IChannelPtr ControllerChannel_;
    const TInputAdmissionPoolPtr AdmissionPool_;
    const TCallback<void(TError)> ReportControlRpcError_;
    const NConcurrency::TPeriodicExecutorPtr Executor_;

    TAtomicObject<TRpcSettings> RpcSettings_;

    std::string SessionId_;
    ui64 Sequence_ = 0;

    void StartHeartbeats();
    void SendHeartbeat();
};

DEFINE_REFCOUNTED_TYPE(TAdaptiveThrottlerWorker);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NDistributedThrottler
