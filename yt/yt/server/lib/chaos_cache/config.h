#pragma once

#include "public.h"

#include <yt/yt/ytlib/chaos_client/public.h>

#include <yt/yt/core/misc/cache_config.h>

namespace NYT::NChaosCache {

////////////////////////////////////////////////////////////////////////////////

struct TChaosCacheConfig
    : public TSlruCacheConfig
{
    NChaosClient::TReplicationCardsWatcherConfigPtr ReplicationCardsWatcher;
    NChaosClient::TChaosLeasesWatcherConfigPtr ChaosLeasesWatcher;
    TDuration UnwatchedCardExpirationDelay;
    TDuration UnwatchedLeaseExpirationDelay;
    int WorkerThreadCount;
    NChaosClient::TChaosReplicationCardUpdatesBatcherConfigPtr ReplicationCardUpdateBatcher;
    NChaosClient::TChaosLeasePingsBatcherConfigPtr ChaosLeasePingsBatcher;

    REGISTER_YSON_STRUCT(TChaosCacheConfig);

    static void Register(TRegistrar);
};

DEFINE_REFCOUNTED_TYPE(TChaosCacheConfig)

////////////////////////////////////////////////////////////////////////////////

struct TChaosCacheServiceDynamicConfig
    : public NYTree::TYsonStruct
{
    NChaosClient::TChaosLeasePingsBatcherDynamicConfigPtr ChaosLeasePingsBatcher;

    REGISTER_YSON_STRUCT(TChaosCacheServiceDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TChaosCacheServiceDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChaosCache
