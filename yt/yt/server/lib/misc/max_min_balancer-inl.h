#ifndef MAX_MIN_BALANCER_INL_H_
#error "Direct inclusion of this file is not allowed, include max_min_balancer.h"
// For the sake of sane code completion.
#include "max_min_balancer.h"
#endif

#include <algorithm>
#include <cmath>

namespace NYT::NServer {

////////////////////////////////////////////////////////////////////////////////

template <typename T, typename W>
TDecayingMaxMinBalancer<T, W>::TDecayingMaxMinBalancer(
    W decayFactor,
    TDuration decayInterval)
    : DecayFactor_(decayFactor)
    , DecayInterval_(NProfiling::DurationToCpuDuration(decayInterval))
    , NextDecayInstant_(NProfiling::GetCpuInstant() + DecayInterval_)
{
    YT_VERIFY(DecayInterval_ > 0);
}

template <typename T, typename W>
void TDecayingMaxMinBalancer<T, W>::AddContender(T contender, W initialWeight)
{
    YT_VERIFY(TryAddContender(contender, initialWeight));
}

template <typename T, typename W>
bool TDecayingMaxMinBalancer<T, W>::TryAddContender(T contender, W initialWeight)
{
    return ContenderToWeight_.emplace(contender, initialWeight).second;
}

template <typename T, typename W>
std::optional<T> TDecayingMaxMinBalancer<T, W>::ChooseWinner() const
{
    if (ContenderToWeight_.empty()) {
        return std::nullopt;
    } else {
        auto it = std::min_element(
            ContenderToWeight_.begin(),
            ContenderToWeight_.end(),
            [] (const auto& lhs, const auto& rhs) { return lhs.second < rhs.second; });
        return it->first;
    }
}

template <typename T, typename W>
template <typename R>
std::optional<T> TDecayingMaxMinBalancer<T, W>::ChooseRangeWinner(R&& range) const
{
    std::optional<T> result;
    std::optional<W> resultWeight;
    for (auto contender : range) {
        auto it = ContenderToWeight_.find(contender);
        YT_VERIFY(it != ContenderToWeight_.end());
        auto contenderWeight = it->second;

        if (!result || contenderWeight < *resultWeight) {
            result = contender;
            resultWeight = contenderWeight;
        }
    }

    return result;
}

template <typename T, typename W>
void TDecayingMaxMinBalancer<T, W>::AddWeight(T winner, W extraWeight)
{
    MaybeDecay();

    auto it = ContenderToWeight_.find(winner);
    YT_VERIFY(it != ContenderToWeight_.end());

    it->second += extraWeight;
}

template <typename T, typename W>
void TDecayingMaxMinBalancer<T, W>::ResetWeights()
{
    for (auto& [_, weight] : ContenderToWeight_) {
        weight = W();
    }
}

template <typename T, typename W>
void TDecayingMaxMinBalancer<T, W>::MaybeDecay()
{
    auto now = NProfiling::GetCpuInstant();
    if (now < NextDecayInstant_) {
        return;
    }

    auto decayCount = (now - NextDecayInstant_) / DecayInterval_ + 1;
    auto decayFactor = std::pow(DecayFactor_, decayCount);
    for (auto& contender : ContenderToWeight_) {
        contender.second *= decayFactor;
    }
    NextDecayInstant_ += decayCount * DecayInterval_;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NServer
