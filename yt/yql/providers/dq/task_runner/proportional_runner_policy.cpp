#include "proportional_runner_policy.h"

#include <util/generic/yexception.h>

#include <algorithm>
#include <iterator>
#include <queue>
#include <tuple>

namespace NYql::NTaskRunnerProxy {

bool TProportionalRunnerKey::operator<(const TProportionalRunnerKey& other) const
{
    return std::tie(ObjectId, EnablePorto, MemoryLimit, Layer) <
           std::tie(other.ObjectId, other.EnablePorto, other.MemoryLimit, other.Layer);
}

namespace {

struct TCandidate {
    const TProportionalRunnerKey* Key = nullptr;
    ui32 Count = 0;
    ui32 Age = 0;
    bool Incumbent = false;
    int Quota = 0;
    i64 Deficit = 0; // budget * count - quota * total weight
};

void Distribute(TVector<TCandidate>* selected, int budget)
{
    i64 weight = 0;
    for (const auto& candidate : *selected) {
        weight += candidate.Count;
    }

    i64 assigned = 0;
    for (auto& candidate : *selected) {
        const i64 share = static_cast<i64>(budget) * candidate.Count;
        candidate.Quota = std::max<i64>(1, share / weight);
        candidate.Deficit = share - candidate.Quota * weight;
        assigned += candidate.Quota;
    }
    if (assigned == budget) {
        return;
    }

    // Add the slot to the largest deficit. When mandatory minima cost too
    // many slots, remove from the smallest deficit in the reverse tie order.
    const int step = assigned < budget ? 1 : -1;
    const auto lowerPriority = [step] (const TCandidate* a, const TCandidate* b) {
        if (step < 0) {
            std::swap(a, b);
        }
        if (a->Deficit != b->Deficit) {
            return a->Deficit < b->Deficit;
        }
        if (a->Count != b->Count) {
            return a->Count < b->Count;
        }
        return *b->Key < *a->Key;
    };
    std::priority_queue<TCandidate*, TVector<TCandidate*>, decltype(lowerPriority)> queue(lowerPriority);
    for (auto& candidate : *selected) {
        if (step > 0 || candidate.Quota > 1) {
            queue.push(&candidate);
        }
    }
    while (assigned != budget) {
        auto* candidate = queue.top();
        queue.pop();
        candidate->Quota += step;
        candidate->Deficit -= step * weight;
        assigned += step;
        if (step > 0 || candidate->Quota > 1) {
            queue.push(candidate);
        }
    }
}

} // namespace

TProportionalRunnerPolicy::TProportionalRunnerPolicy(int budget, ui32 windowSize, TMaybe<TProportionalRunnerKey> bootstrapKey)
    : Budget(budget)
    , WindowSize(windowSize)
    , Bootstrap(budget > 0 && bootstrapKey.Defined())
{
    Y_ENSURE(budget >= 0, "Proportional runner pool budget must be nonnegative");
    Y_ENSURE(windowSize >= 3 && windowSize <= 4096, "Proportional runner pool window must be in [3, 4096]");
    Window.reserve(windowSize);
    if (Bootstrap) {
        Quotas.emplace(*bootstrapKey, budget);
    }
}

void TProportionalRunnerPolicy::Observe(const TProportionalRunnerKey& key)
{
    const auto entry = Frequencies.try_emplace(key).first;
    ++entry->second.Count;
    entry->second.LastSlot = NextSlot;
    if (Window.size() == WindowSize) {
        const auto old = Window[NextSlot];
        if (--old->second.Count == 0) {
            Frequencies.erase(old);
        }
        Window[NextSlot] = entry;
    } else {
        Window.push_back(entry);
    }
    NextSlot = (NextSlot + 1) % WindowSize;
    if (!Budget) {
        return;
    }

    TVector<TCandidate> candidates;
    candidates.reserve(Frequencies.size());
    for (const auto& [observedKey, stats] : Frequencies) {
        const bool incumbent = !Bootstrap && Quotas.contains(observedKey);
        if (incumbent || stats.Count >= 3) {
            const ui32 age = (NextSlot + WindowSize - 1 - stats.LastSlot) % WindowSize;
            candidates.push_back({
                .Key = &observedKey,
                .Count = stats.Count,
                .Age = age,
                .Incumbent = incumbent,
            });
        }
    }
    if (Bootstrap && candidates.empty() && Window.size() < WindowSize) {
        return;
    }
    if (candidates.empty()) {
        Bootstrap = false;
        Quotas.clear();
        return;
    }

    if (std::ssize(candidates) > Budget) {
        const auto preferred = [] (const TCandidate& a, const TCandidate& b) {
            if (a.Count != b.Count) {
                return a.Count > b.Count;
            }
            if (a.Incumbent != b.Incumbent) {
                return a.Incumbent;
            }
            // Distinct keys have distinct last observations.
            return a.Age < b.Age;
        };
        std::nth_element(candidates.begin(), candidates.begin() + Budget, candidates.end(), preferred);
        candidates.resize(Budget);
    }

    Distribute(&candidates, Budget);
    TMap<TProportionalRunnerKey, int> targets;
    for (const auto& candidate : candidates) {
        targets.emplace(*candidate.Key, candidate.Quota);
    }
    Quotas.swap(targets);
    Bootstrap = false;
}

const TMap<TProportionalRunnerKey, int>& TProportionalRunnerPolicy::GetTargets() const
{
    return Quotas;
}

bool TProportionalRunnerPolicy::HasRecentDemand(const TProportionalRunnerKey& key) const
{
    return Frequencies.contains(key);
}

} // namespace NYql::NTaskRunnerProxy
