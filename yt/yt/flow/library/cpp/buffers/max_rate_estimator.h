#pragma once

#include <util/datetime/base.h>

#include <optional>
#include <vector>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

//! Finite recent drain measurements over a monotonic cumulative counter:
//! bucket maximum, clean byte/time mean, and a peak observed at a finer cadence.
//! Zero buckets expire old evidence; unfilled history contributes no samples.
class TMaxRateEstimator
{
public:
    static constexpr size_t DefaultBucketCount = 8;

    //! Changing the count drops the collected buckets: the estimate restarts.
    void SetBucketCount(size_t count);

    //! Marks eligibility for the observed interval, including non-closing ticks.
    //! |cumulative| must be monotonically non-decreasing.
    void Update(
        double cumulative,
        TInstant now,
        TDuration bucketDuration,
        bool clean = true,
        bool ownLimitReached = false,
        TDuration observationDuration = TDuration::Zero(),
        bool ownGrant = true);

    std::optional<double> GetMaxRate() const;
    std::optional<double> GetMeanRate() const;
    std::optional<double> GetMaxObservedRate() const;
    //! Excludes intervals containing pool-cut or below-floor grants.
    std::optional<double> GetMaxOwnGrantRate(bool includeObservations) const;
    double GetMaxDelta() const;
    bool HasRecentOwnLimitReached() const;
    i64 GetFilledBucketCount() const;

private:
    struct TBucket
    {
        double Delta = 0;
        double Seconds = 0;
        bool Clean = true;
        bool OwnLimitReached = false;
        std::optional<double> ObservedPeak;
        bool OwnGrant = true;
        std::optional<double> OwnGrantObservedPeak;
    };

    std::vector<TBucket> Buckets_ = std::vector<TBucket>(DefaultBucketCount);
    size_t FilledBuckets_ = 0;
    size_t NextIndex_ = 0;

    std::optional<TInstant> BucketStart_;
    double BucketStartCumulative_ = 0;
    bool BucketClean_ = true;
    bool BucketOwnLimitReached_ = false;
    bool BucketOwnGrant_ = true;
    std::optional<TInstant> ObservationStart_;
    double ObservationStartCumulative_ = 0;
    std::optional<double> BucketObservedPeak_;
    bool ObservationOwnGrant_ = true;
    std::optional<double> BucketOwnGrantObservedPeak_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
