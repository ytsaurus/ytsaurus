#include "downed_cell_tracker.h"
#include "config.h"

#include <yt/yt/client/object_client/helpers.h>

namespace NYT::NHiveClient {

using namespace NElection;
using namespace NObjectClient;
using namespace NThreading;

////////////////////////////////////////////////////////////////////////////////

TDownedCellTracker::TDownedCellTracker(const TDownedCellTrackerConfigPtr& config)
    : ChaosCellExpirationTime_(config->ChaosCellExpirationTime)
    , TabletCellExpirationTime_(config->TabletCellExpirationTime)
{ }

void TDownedCellTracker::Reconfigure(const TDownedCellTrackerConfigPtr& config)
{
    ChaosCellExpirationTime_ = config->ChaosCellExpirationTime;
    TabletCellExpirationTime_ = config->TabletCellExpirationTime;
}

std::vector<TCellId> TDownedCellTracker::RetainDowned(const std::vector<TCellId>& candidates, TInstant now)
{
    std::vector<TCellId> result;
    if (IsEmpty_.load()) {
        return result;
    }

    result.reserve(candidates.size());

    auto guard = Guard(SpinLock_);
    if (GuardedExpire(now, guard)) {
        return result;
    }

    for (const auto& id : candidates) {
        if (DownedCellIds_.find(id) != DownedCellIds_.end()) {
            result.push_back(id);
        }
    }

    return result;
}

TCellId TDownedCellTracker::ChooseOne(const std::vector<TCellId>& candidates, TInstant now)
{
    if (IsEmpty_.load()) {
        // Fast path.
        return candidates[RandomNumber(candidates.size())];
    }

    // Slow path.
    int candidatesCount = candidates.size();

    std::vector<TCellId> notBannedCandidates;
    notBannedCandidates.reserve(candidatesCount);

    auto firstToExpireCandidate = NullCellId;
    auto firstToExpireCandidateExpiration = TInstant::Max();

    {
        auto guard = Guard(SpinLock_);
        if (GuardedExpire(now, guard)) {
            guard.Release();
            return candidates[RandomNumber(static_cast<ui32>(candidatesCount))];
        }

        for (const auto& candidateCellId : candidates) {
            if (auto it = DownedCellIds_.find(candidateCellId); it == DownedCellIds_.end()) {
                notBannedCandidates.push_back(candidateCellId);
            } else if (notBannedCandidates.empty()) {
                auto expirationInstant = it->second->first;
                if (expirationInstant < firstToExpireCandidateExpiration || firstToExpireCandidate == NullCellId) {
                    firstToExpireCandidate = candidateCellId;
                    firstToExpireCandidateExpiration = expirationInstant;
                }
            }
        }
    }

    if (notBannedCandidates.empty()) {
        return firstToExpireCandidate;
    }

    return notBannedCandidates[RandomNumber(notBannedCandidates.size())];
}

void TDownedCellTracker::Update(
    const std::vector<TCellId>& toRemove,
    const std::vector<TCellId>& toAdd,
    TInstant now)
{
    auto guard = Guard(SpinLock_);
    for (const auto& id : toRemove) {
        if (auto it = DownedCellIds_.find(id); it != DownedCellIds_.end()) {
            GetExpirationList(id).erase(it->second);
            DownedCellIds_.erase(it);
        }
    }

    CleanupExpired(now, guard);

    bool empty = DownedCellIds_.empty();
    for (const auto& id : toAdd) {
        auto expirationTime = GetExpirationTime(id, now);
        if (expirationTime == now) {
            continue;
        }

        auto& expirationList = GetExpirationList(id);
        if (auto [downedCellIdsIt, inserted] = DownedCellIds_.try_emplace(id, expirationList.end()); inserted) {
            if (empty) {
                empty = false;
                if (IsEmpty_.load()) {
                    IsEmpty_.store(false);
                }
            }

            auto it = expirationList.emplace(
                expirationList.end(),
                expirationTime,
                id);

            downedCellIdsIt->second = it;
        }
    }

    if (empty && !IsEmpty_.load()) {
        IsEmpty_.store(true);
    }
}

bool TDownedCellTracker::GuardedExpire(TInstant now, const TGuard<TSpinLock>& guard)
{
    YT_VERIFY(SpinLock_.IsLocked());

    if (IsEmpty_.load()) {
        return true;
    }

    CleanupExpired(now, guard);

    if (DownedCellIds_.empty()) {
        IsEmpty_.store(true);
    }

    return IsEmpty_.load();
}

void TDownedCellTracker::CleanupExpired(TInstant now, const TGuard<TSpinLock>& guard)
{
    YT_VERIFY(SpinLock_.IsLocked());

    RemoveExpiredCells(&ChaosCellExpirationList_, now, guard);
    RemoveExpiredCells(&TabletCellExpirationList_, now, guard);
}

void TDownedCellTracker::RemoveExpiredCells(
    TExpirationListType* expirationList,
    TInstant now,
    const TGuard<TSpinLock>& /*guard*/)
{
    YT_VERIFY(SpinLock_.IsLocked());

    while (!expirationList->empty() && expirationList->front().first <= now) {
        DownedCellIds_.erase(expirationList->front().second);
        expirationList->pop_front();
    }
}

TDownedCellTracker::TExpirationListType& TDownedCellTracker::GetExpirationList(TCellId cellId)
{
    return TypeFromId(cellId) == EObjectType::ChaosCell ? ChaosCellExpirationList_ : TabletCellExpirationList_;
}

TInstant TDownedCellTracker::GetExpirationTime(TCellId cellId, TInstant now) const
{
    auto expirationDuration = TypeFromId(cellId) == EObjectType::ChaosCell
        ? ChaosCellExpirationTime_.load()
        : TabletCellExpirationTime_.load();

    return now + expirationDuration;
}

bool TDownedCellTracker::IsEmpty() const
{
    return IsEmpty_.load();
}

bool TDownedCellTracker::IsDowned(TCellId cellId) const
{
    auto guard = Guard(SpinLock_);
    return DownedCellIds_.contains(cellId);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NHiveClient

