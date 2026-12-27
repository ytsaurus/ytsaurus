#include "performance_counters.h"

namespace NYT::NQueueAgent {

////////////////////////////////////////////////////////////////////////////////

const TEmaCounterWindowDurations<TPerformanceCounters::WindowCount> TPerformanceCounters::WindowDurations = {
    TDuration::Minutes(1),
    TDuration::Hours(1),
    TDuration::Days(1),
};

void TPerformanceCounters::Merge(const TPerformanceCounters& other, TInstant currentTimestamp)
{
    currentTimestamp = std::max({
        currentTimestamp,
        RowCount.LastTimestamp.value_or(TInstant::Zero()),
        DataWeight.LastTimestamp.value_or(TInstant::Zero()),
        other.RowCount.LastTimestamp.value_or(TInstant::Zero()),
        other.DataWeight.LastTimestamp.value_or(TInstant::Zero()),
    });

    RowCountRateEstimate = GetRowCountRate() + other.GetRowCountRate();
    DataWeightRateEstimate = GetDataWeightRate() + other.GetDataWeightRate();

    RowCount.Merge(other.RowCount, currentTimestamp);
    DataWeight.Merge(other.DataWeight, currentTimestamp);
}

double TPerformanceCounters::GetRowCountRate() const
{
    return RowCountRateEstimate.value_or(RowCount.ImmediateRate);
}

double TPerformanceCounters::GetDataWeightRate() const
{
    return DataWeightRateEstimate.value_or(DataWeight.ImmediateRate);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueueAgent
