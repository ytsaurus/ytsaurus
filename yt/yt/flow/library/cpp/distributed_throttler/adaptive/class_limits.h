#pragma once

#include <yt/yt/flow/library/cpp/distributed_throttler/public.h>

#include <util/datetime/base.h>

#include <deque>
#include <optional>
#include <string>
#include <vector>

namespace NYT::NFlow::NDistributedThrottler {

////////////////////////////////////////////////////////////////////////////////

struct TPartitionSample
{
    std::string ClientId;
    std::string ComputationId;
    TQuotaClassId ClassId;
    TPriority Priority = 0;
    i64 Admitted = 0;
    bool Active = false;
    bool QuotaLimited = true;
    bool NeedsWholeToken = false;
    i64 UnmetImmediateDemand = 0;
};

class TPartitionProgress
{
public:
    void Update(TPartitionSample sample, TDuration now);

    void ExpireObservations(TDuration now);

    const TPartitionSample& GetSample() const;
    std::optional<double> GetDensity() const;
    std::optional<double> GetDemandLimit() const;
    std::optional<ui64> GetMaxTimestamp() const;

private:
    struct TPoint
    {
        TDuration Time;
        ui64 Timestamp = 0;
        i64 Admitted = 0;
    };

    TPartitionSample Sample_;
    std::deque<TPoint> Points_;
    std::optional<ui64> MaxTimestamp_;
    std::optional<double> Density_;
    TDuration DensityStartTime_;

    TDuration LastUpdateTime_;
    std::optional<TDuration> LastActiveTime_;
    std::optional<double> PreviousUnconstrainedRate_;
    std::optional<double> DemandLimit_;

    void RecomputeWindow(TDuration now);
};

//! Returns the rates of the supplied partitions in the same order.
std::vector<double> AllocatePartitionRates(
    const TDynamicThrottlerSpec& spec,
    const THashMap<TQuotaClassId, double>& classWeights,
    const std::vector<const TPartitionProgress*>& partitions);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NDistributedThrottler
