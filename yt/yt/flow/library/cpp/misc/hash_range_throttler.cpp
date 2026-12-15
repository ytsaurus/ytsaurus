#include "hash_range_throttler.h"

#include <yt/yt/core/concurrency/config.h>

#include <util/generic/ymath.h>

#include <algorithm>
#include <cmath>
#include <limits>

namespace NYT::NFlow {
namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 HashBlockSize = 1ULL << 20;

NConcurrency::TThroughputThrottlerConfigPtr MakeThrottlerConfig(THashRangeThrottler::TConfig config)
{
    auto result = New<NConcurrency::TThroughputThrottlerConfig>();
    if (!config.SweepPeriod) {
        return result;
    }

    auto blockCount = std::max<ui64>(1, CeilDiv(config.HashCount, HashBlockSize));
    auto blockPeriod = TDuration::MicroSeconds(CeilDiv(config.SweepPeriod.MicroSeconds(), blockCount));
    result->Period = std::max(config.BurstPeriod, blockPeriod);

    // Keep at least one whole token even when the reciprocal rounds down.
    double rate = blockCount / config.SweepPeriod.SecondsFloat();
    if (rate * result->Period.SecondsFloat() < 1) {
        rate = std::nextafter(1.0 / result->Period.SecondsFloat(), std::numeric_limits<double>::infinity());
    }
    // The underlying throttler converts its available balance to i64 on acquire.
    result->Limit = std::min(rate, (std::numeric_limits<i64>::max() / 2.0) / result->Period.SecondsFloat());
    return result;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

THashRangeThrottler::THashRangeThrottler(
    TConfig config,
    const NLogging::TLogger& logger,
    const NProfiling::TProfiler& profiler)
    : Underlying_(NConcurrency::CreateReconfigurableThroughputThrottler(MakeThrottlerConfig(config), logger, profiler))
{ }

void THashRangeThrottler::Reconfigure(TConfig config)
{
    Underlying_->Reconfigure(MakeThrottlerConfig(config));
}

ui64 THashRangeThrottler::TryAcquireAvailable(ui64 hashCount) const
{
    i64 requested = CeilDiv(hashCount, HashBlockSize);
    auto granted = Underlying_->TryAcquireAvailable(requested);
    return granted == requested ? hashCount : granted * HashBlockSize;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
