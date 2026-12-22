#pragma once

#include "class_limits.h"

#include <yt/yt/core/actions/public.h>

#include <yt/yt/core/concurrency/public.h>

#include <yt/yt/core/misc/error.h>

#include <yt/yt/library/profiling/sensor.h>

#include <util/datetime/uptime.h>

#include <util/generic/hash.h>

#include <functional>
#include <mutex>
#include <optional>

namespace NYT::NFlow::NDistributedThrottler {

////////////////////////////////////////////////////////////////////////////////

struct TRateExchangeRequest
{
    TThrottlerId ThrottlerId;
    std::string WorkerId;
    std::string SessionId;
    ui64 Sequence = 0;
    std::vector<TPartitionSample> Samples;
};

struct TRateExchangeResponse
{
    bool HandshakeRequired = false;
    std::optional<double> Rate = 0;
    TDuration LeaseTimeout;
    THashMap<TQuotaClassId, double> ClassWeights;
    THashMap<std::string, double> ClientWeights;
};

class TAdaptiveThrottlerController
    : public TRefCounted
{
public:
    explicit TAdaptiveThrottlerController(
        IInvokerPtr invoker,
        NProfiling::TProfiler profiler = {},
        std::function<TDuration()> clock = Uptime);
    ~TAdaptiveThrottlerController() override;

    TErrorOr<std::string> Handshake(const TThrottlerId& throttlerId, const std::string& workerId);
    TErrorOr<TRateExchangeResponse> Request(TRateExchangeRequest request);

    void Reconfigure(const THashMap<TThrottlerId, TDynamicThrottlerSpecPtr>& specs);

private:
    friend struct TAdaptiveThrottlerControllerTestPeer;

    struct TWorker
        : private TNonCopyable
    {
        NConcurrency::TDelayedExecutorCookie ExpirationCookie;
        std::string SessionId;
        TDuration Deadline;
        ui64 Sequence = 0;
        THashMap<std::string, TPartitionProgress> Partitions;
        TRateExchangeResponse Reply;

        ~TWorker();
    };

    struct TThrottler
    {
        TDynamicThrottlerSpecPtr Spec;
        NProfiling::TGauge LimitGauge;
        THashMap<std::string, TWorker> Workers;
    };

    const IInvokerPtr Invoker_;
    const NProfiling::TProfiler Profiler_;
    const std::function<TDuration()> Clock_;

    std::mutex Mutex_;
    THashMap<TThrottlerId, TThrottler> Throttlers_;

    void ScheduleExpiration(
        const TThrottlerId& throttlerId,
        const std::string& workerId,
        TWorker* worker,
        TDuration delay);
    void OnLeaseExpired(const TThrottlerId& throttlerId, const std::string& workerId, const std::string& sessionId);

    static TWorker* FindLiveWorker(TThrottler* throttler, const std::string& workerId);
};

DEFINE_REFCOUNTED_TYPE(TAdaptiveThrottlerController);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NDistributedThrottler
