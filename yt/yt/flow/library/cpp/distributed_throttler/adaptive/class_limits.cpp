#include "class_limits.h"

#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/timestamp_statistics.h>

#include <algorithm>
#include <cmath>
#include <iterator>
#include <limits>
#include <string_view>

namespace NYT::NFlow::NDistributedThrottler {

////////////////////////////////////////////////////////////////////////////////

namespace {

constexpr auto ObservationWindow = TDuration::Minutes(2);
constexpr size_t MinPointCount = 5;
constexpr double LowerPriorityShare = 0.05;
constexpr ui64 UnknownPriorityLevel = std::numeric_limits<ui64>::max();
constexpr double DemandHeadroom = 1.25;

struct TRateShare
{
    double Weight = 1;
    double Demand = 0;
    double Rate = 0;
    std::vector<TRateShare*> Children;

    void Add(TRateShare* child)
    {
        Children.push_back(child);
        Demand += child->Demand;
    }

    void Allocate(double budget)
    {
        Rate = budget;
        if (Children.empty()) {
            return;
        }

        long double totalWeight = 0;
        for (const auto* child : Children) {
            totalWeight += child->Weight;
        }
        if (budget >= Demand) {
            // Keep spare rate available for growth once all observed demands are covered.
            auto surplusPerWeight = (budget - Demand) / totalWeight;
            for (auto* child : Children) {
                child->Allocate(static_cast<double>(child->Demand + surplusPerWeight * child->Weight));
            }
            return;
        }

        long double scale = Rate / totalWeight;
        auto demandPerWeight = [] (const TRateShare* share) {
            return static_cast<long double>(share->Demand) / share->Weight;
        };
        if (std::ranges::any_of(Children, [&] (const auto* child) {
                return demandPerWeight(child) < scale;
            })) {
            // Satisfy the smallest demands first. The remaining children share the rest by weight.
            std::ranges::sort(Children, {}, demandPerWeight);
            std::vector<long double> remainingWeights(Children.size() + 1);
            for (size_t i = Children.size(); i > 0; --i) {
                remainingWeights[i - 1] = remainingWeights[i] + Children[i - 1]->Weight;
            }
            long double remainingRate = Rate;
            for (size_t i = 0; i < Children.size(); ++i) {
                scale = remainingRate / remainingWeights[i];
                if (demandPerWeight(Children[i]) >= scale) {
                    break;
                }
                remainingRate -= Children[i]->Demand;
            }
        }
        for (auto* child : Children) {
            child->Allocate(std::min(child->Demand, static_cast<double>(scale * child->Weight)));
        }
    }
};

} // namespace

void TPartitionProgress::Update(TPartitionSample sample, TDuration now)
{
    if (sample.Admitted < Sample_.Admitted || sample.ComputationId != Sample_.ComputationId) {
        Points_.clear();
        Density_.reset();
    }
    // A partition may skip heartbeat intervals while another partition on the worker processes input.
    if (!LastActiveTime_ || now - *LastActiveTime_ > ObservationWindow || sample.QuotaLimited ||
        sample.ClassId != Sample_.ClassId || sample.ComputationId != Sample_.ComputationId ||
        sample.Admitted < Sample_.Admitted)
    {
        PreviousUnconstrainedRate_.reset();
        DemandLimit_.reset();
    } else if (sample.Active && now > LastUpdateTime_) {
        auto elapsed = (now - LastUpdateTime_).SecondsFloat();
        // Unserved synchronous units measure demand even while a previous admission is in debt.
        auto admitted = sample.Admitted - Sample_.Admitted;
        auto rate = std::max(1.0, static_cast<double>(admitted) + sample.UnmetImmediateDemand) / elapsed;
        if (PreviousUnconstrainedRate_) {
            DemandLimit_ = DemandHeadroom * std::max(rate, *PreviousUnconstrainedRate_);
        }
        PreviousUnconstrainedRate_ = rate;
    }
    LastUpdateTime_ = now;
    if (sample.Active) {
        LastActiveTime_ = now;
    }
    Sample_ = std::move(sample);
    if (Sample_.Priority != 0) {
        auto timestamp = GetOrderingKeyTimestamp(TSystemTimestamp(Sample_.Priority));
        if (!Points_.empty() && Points_.back().Timestamp == timestamp && Points_.back().Admitted == Sample_.Admitted) {
            Points_.back().Time = now;
        } else {
            Points_.push_back({now, timestamp, Sample_.Admitted});
        }
    }
    RecomputeWindow(now);
}

void TPartitionProgress::ExpireObservations(TDuration now)
{
    if ((!Points_.empty() && now - Points_.front().Time > ObservationWindow) ||
        (Density_ && now - DensityStartTime_ > ObservationWindow))
    {
        RecomputeWindow(now);
    }
}

void TPartitionProgress::RecomputeWindow(TDuration now)
{
    while (!Points_.empty() && now - Points_.front().Time > ObservationWindow) {
        Points_.pop_front();
    }
    auto [minimum, maximum] = std::minmax_element(Points_.begin(), Points_.end(), [] (const TPoint& lhs, const TPoint& rhs) {
        return lhs.Timestamp < rhs.Timestamp;
    });
    MaxTimestamp_ = Points_.empty() ? std::nullopt : std::optional(maximum->Timestamp);
    if (Points_.size() < MinPointCount || minimum->Timestamp == maximum->Timestamp) {
        Density_.reset();
        return;
    }
    if (maximum->Admitted > minimum->Admitted) {
        Density_ = static_cast<double>(maximum->Admitted - minimum->Admitted) / (maximum->Timestamp - minimum->Timestamp);
        DensityStartTime_ = minimum->Time;
    } else if (now - DensityStartTime_ > ObservationWindow) {
        Density_.reset();
    }
}

const TPartitionSample& TPartitionProgress::GetSample() const
{
    return Sample_;
}

std::optional<ui64> TPartitionProgress::GetMaxTimestamp() const
{
    return MaxTimestamp_;
}

std::optional<double> TPartitionProgress::GetDensity() const
{
    return Density_;
}

std::optional<double> TPartitionProgress::GetDemandLimit() const
{
    return DemandLimit_;
}

////////////////////////////////////////////////////////////////////////////////

std::vector<double> AllocatePartitionRates(
    const TDynamicThrottlerSpec& spec,
    const THashMap<TQuotaClassId, double>& classWeights,
    const std::vector<const TPartitionProgress*>& partitions)
{
    struct TComputation
    {
        ui64 LatestTimestamp = 0;
        double TotalDensity = 0;
        int DensityCount = 0;
    };

    struct TClassBudget
    {
        ui64 BestLevel = UnknownPriorityLevel;
        TRateShare Class;
        TRateShare Top;
        TRateShare Lower;
    };

    auto resolveClass = [&] (const TQuotaClassId& id) -> const TQuotaClassId& {
        return classWeights.contains(id) ? id : DefaultQuotaClassId;
    };
    auto peerGroup = [] (const TPartitionSample& sample) {
        auto level = sample.Priority == 0
            ? UnknownPriorityLevel
            : GetOrderingKeyClass(TSystemTimestamp(sample.Priority));
        return std::pair(std::string_view(sample.ComputationId), level);
    };

    THashMap<std::pair<std::string_view, ui64>, TComputation> computations;
    THashMap<TQuotaClassId, TClassBudget> budgets;
    for (const auto* partition : partitions) {
        const auto& sample = partition->GetSample();
        if (sample.Active && sample.Priority != 0) {
            auto peers = peerGroup(sample);
            const auto& classId = resolveClass(sample.ClassId);
            auto& budget = budgets[classId];
            budget.BestLevel = std::min(budget.BestLevel, peers.second);

            auto& computation = computations[peers];
            computation.LatestTimestamp = std::max(computation.LatestTimestamp, partition->GetMaxTimestamp().value_or(0));
            if (auto density = partition->GetDensity()) {
                computation.TotalDensity += *density;
                ++computation.DensityCount;
            }
        }
    }

    std::vector<TRateShare> shares(partitions.size());
    for (ssize_t partitionIndex = 0; partitionIndex < std::ssize(partitions); ++partitionIndex) {
        const auto& partition = *partitions[partitionIndex];
        const auto& sample = partition.GetSample();
        if (!sample.Active) {
            continue;
        }
        const auto peers = peerGroup(sample);
        auto& share = shares[partitionIndex];
        if (sample.Priority != 0) {
            const auto& computation = computations.at(peers);
            // A new partition starts with its peers' mean cost per second of event time.
            share.Weight = partition.GetDensity().value_or(computation.DensityCount > 0
                    ? computation.TotalDensity / computation.DensityCount
                    : 1.0);
            if (auto timestamp = partition.GetMaxTimestamp()) {
                auto lag = computation.LatestTimestamp - *timestamp;
                share.Weight *= std::pow(1.0 + lag / spec.Adaptive->AcceptableLag.SecondsFloat(),
                    std::log2(1.0 + spec.Adaptive->DoublingBoost));
            }
        }
        share.Demand = std::numeric_limits<double>::infinity();
        if (auto limit = partition.GetDemandLimit()) {
            share.Demand = *limit;
            if (sample.NeedsWholeToken) {
                // TryAcquireAvailable needs at least one whole unit in the local bucket.
                share.Demand = std::max(share.Demand, DemandHeadroom / spec.Adaptive->LocalBucketPeriod.SecondsFloat());
            }
        }
        auto& budget = budgets[resolveClass(sample.ClassId)];
        auto& level = peers.second == budget.BestLevel ? budget.Top : budget.Lower;
        level.Add(&share);
    }

    TRateShare pipeline;
    for (auto& [classId, budget] : budgets) {
        budget.Class.Weight = GetOrDefault(classWeights, classId, 1.0);
        budget.Top.Weight = 1.0 - LowerPriorityShare;
        budget.Class.Add(&budget.Top);
        if (!budget.Lower.Children.empty()) {
            budget.Lower.Weight = LowerPriorityShare;
            budget.Class.Add(&budget.Lower);
        }
        pipeline.Add(&budget.Class);
    }
    pipeline.Allocate(spec.GetEffectiveLimit().value());

    std::vector<double> rates;
    rates.reserve(shares.size());
    for (const auto& share : shares) {
        rates.push_back(share.Rate);
    }
    return rates;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NDistributedThrottler
