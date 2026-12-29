#pragma once

#include <contrib/ydb/core/resource_pools/resource_pool_settings.h>
#include <contrib/ydb/core/scheme/scheme_pathid.h>

#include <contrib/ydb/library/actors/core/actorid.h>

#include <util/generic/string.h>

#include <optional>

namespace NKikimr::NWorkloadManager::NPrivate {

using NActors::TActorId;

class ITrackerContext {
public:
    virtual ~ITrackerContext() = default;

    virtual TActorId WatchDatabase(const TString& databaseId) = 0;
    virtual TActorId WatchPool(const TString& databaseId, const TString& poolId, ui64 schemeShardId) = 0;
    virtual void StopWatcher(TActorId watcher) = 0;
    virtual void NotifyPoolSettingsChanged(
        const TString& databaseId, const TString& poolId, TActorId subscriber, const std::optional<NResourcePool::TPoolSettings>& config) = 0;
    virtual void RegisterPool(TActorId watcher, TPathId pathId) = 0;
};

}   // namespace NKikimr::NWorkloadManager::NPrivate
