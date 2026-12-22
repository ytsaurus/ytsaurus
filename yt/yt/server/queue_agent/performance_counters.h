#pragma once

#include <yt/yt/core/misc/ema_counter.h>

namespace NYT::NQueueAgent {

////////////////////////////////////////////////////////////////////////////////

//! A couple of EMA counters either for reading or writing.
struct TPerformanceCounters
{
    static constexpr int WindowCount = 3;
    static const TEmaCounterWindowDurations<WindowCount> WindowDurations;

    TEmaCounter<i64, WindowCount> RowCount{WindowDurations};
    TEmaCounter<i64, WindowCount> DataWeight{WindowDurations};

    // Aggregates retain sums of last observed rates, even for different intervals.
    std::optional<double> RowCountRateEstimate;
    std::optional<double> DataWeightRateEstimate;

    void Merge(const TPerformanceCounters& other, TInstant currentTimestamp);
    double GetRowCountRate() const;
    double GetDataWeightRate() const;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueueAgent
