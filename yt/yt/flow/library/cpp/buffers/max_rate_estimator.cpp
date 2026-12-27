#include "max_rate_estimator.h"

#include <algorithm>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

void TMaxRateEstimator::SetBucketCount(size_t count)
{
    count = std::max<size_t>(count, 1);
    if (count == Buckets_.size()) {
        return;
    }
    Buckets_.assign(count, {});
    FilledBuckets_ = 0;
    NextIndex_ = 0;
    BucketStart_.reset();
    BucketClean_ = true;
    BucketOwnLimitReached_ = false;
    BucketOwnGrant_ = true;
    ObservationStart_.reset();
    BucketObservedPeak_.reset();
    ObservationOwnGrant_ = true;
    BucketOwnGrantObservedPeak_.reset();
}

void TMaxRateEstimator::Update(
    double cumulative,
    TInstant now,
    TDuration bucketDuration,
    bool clean,
    bool ownLimitReached,
    TDuration observationDuration,
    bool ownGrant)
{
    if (BucketStart_) {
        BucketClean_ &= clean;
        BucketOwnLimitReached_ |= ownLimitReached;
        BucketOwnGrant_ &= ownGrant;
    }
    if (ObservationStart_) {
        ObservationOwnGrant_ &= ownGrant;
    }
    if (!ObservationStart_) {
        ObservationStart_ = now;
        ObservationStartCumulative_ = cumulative;
    } else {
        auto elapsed = now - *ObservationStart_;
        auto duration = observationDuration > TDuration::Zero() ? observationDuration : bucketDuration;
        if (elapsed >= duration && elapsed > TDuration::Zero()) {
            double rate = (cumulative - ObservationStartCumulative_) / elapsed.SecondsFloat();
            BucketObservedPeak_ = std::max(BucketObservedPeak_.value_or(rate), rate);
            if (ObservationOwnGrant_) {
                BucketOwnGrantObservedPeak_ = std::max(BucketOwnGrantObservedPeak_.value_or(rate), rate);
            }
            ObservationStart_ = now;
            ObservationStartCumulative_ = cumulative;
            ObservationOwnGrant_ = true;
        }
    }
    if (!BucketStart_) {
        BucketStart_ = now;
        BucketStartCumulative_ = cumulative;
        return;
    }
    auto elapsed = now - *BucketStart_;
    if (elapsed < bucketDuration || elapsed <= TDuration::Zero()) {
        return;
    }
    Buckets_[NextIndex_] = {
        .Delta = cumulative - BucketStartCumulative_,
        .Seconds = elapsed.SecondsFloat(),
        .Clean = BucketClean_,
        .OwnLimitReached = BucketOwnLimitReached_,
        .ObservedPeak = BucketObservedPeak_,
        .OwnGrant = BucketOwnGrant_,
        .OwnGrantObservedPeak = BucketOwnGrantObservedPeak_,
    };
    NextIndex_ = (NextIndex_ + 1) % Buckets_.size();
    FilledBuckets_ = std::min(FilledBuckets_ + 1, Buckets_.size());
    BucketStart_ = now;
    BucketStartCumulative_ = cumulative;
    BucketClean_ = true;
    BucketOwnLimitReached_ = false;
    BucketOwnGrant_ = true;
    BucketObservedPeak_.reset();
    BucketOwnGrantObservedPeak_.reset();
}

std::optional<double> TMaxRateEstimator::GetMaxRate() const
{
    if (FilledBuckets_ == 0) {
        return std::nullopt;
    }
    double rate = 0;
    for (i64 index = 0; index < GetFilledBucketCount(); ++index) {
        rate = std::max(rate, Buckets_[index].Delta / Buckets_[index].Seconds);
    }
    return rate;
}

std::optional<double> TMaxRateEstimator::GetMeanRate() const
{
    double delta = 0;
    double seconds = 0;
    for (i64 index = 0; index < GetFilledBucketCount(); ++index) {
        if (Buckets_[index].Clean) {
            delta += Buckets_[index].Delta;
            seconds += Buckets_[index].Seconds;
        }
    }
    return seconds > 0 ? std::optional(delta / seconds) : std::nullopt;
}

std::optional<double> TMaxRateEstimator::GetMaxObservedRate() const
{
    auto peak = BucketObservedPeak_;
    for (i64 index = 0; index < GetFilledBucketCount(); ++index) {
        if (auto rate = Buckets_[index].ObservedPeak) {
            peak = std::max(peak.value_or(*rate), *rate);
        }
    }
    return peak;
}

std::optional<double> TMaxRateEstimator::GetMaxOwnGrantRate(bool includeObservations) const
{
    auto peak = includeObservations ? BucketOwnGrantObservedPeak_ : std::nullopt;
    for (i64 index = 0; index < GetFilledBucketCount(); ++index) {
        const auto& bucket = Buckets_[index];
        if (bucket.OwnGrant) {
            double rate = bucket.Delta / bucket.Seconds;
            peak = std::max(peak.value_or(rate), rate);
        }
        if (auto rate = includeObservations ? bucket.OwnGrantObservedPeak : std::nullopt) {
            peak = std::max(peak.value_or(*rate), *rate);
        }
    }
    return peak;
}

double TMaxRateEstimator::GetMaxDelta() const
{
    double delta = 0;
    for (i64 index = 0; index < GetFilledBucketCount(); ++index) {
        delta = std::max(delta, Buckets_[index].Delta);
    }
    return delta;
}

bool TMaxRateEstimator::HasRecentOwnLimitReached() const
{
    if (BucketOwnLimitReached_) {
        return true;
    }
    for (i64 index = 0; index < GetFilledBucketCount(); ++index) {
        if (Buckets_[index].OwnLimitReached) {
            return true;
        }
    }
    return false;
}

i64 TMaxRateEstimator::GetFilledBucketCount() const
{
    return static_cast<i64>(FilledBuckets_);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
