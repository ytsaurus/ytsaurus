#pragma once

#include <yt/yt/core/concurrency/throughput_throttler.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

//! Throttles hash spans and reports throughput in blocks of 2^20 hashes.
class THashRangeThrottler
{
public:
    struct TConfig
    {
        ui64 HashCount = 0;
        TDuration SweepPeriod;
        TDuration BurstPeriod = TDuration::Seconds(1);
    };

    THashRangeThrottler(
        TConfig config,
        const NLogging::TLogger& logger,
        const NProfiling::TProfiler& profiler);

    void Reconfigure(TConfig config);
    ui64 TryAcquireAvailable(ui64 hashCount) const;

private:
    const NConcurrency::IReconfigurableThroughputThrottlerPtr Underlying_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
