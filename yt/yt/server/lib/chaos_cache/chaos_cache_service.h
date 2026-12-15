#pragma once

#include "public.h"

#include <yt/yt/server/lib/chaos_cache/public.h>

#include <yt/yt/ytlib/api/native/public.h>

#include <yt/yt/ytlib/chaos_client/public.h>

#include <yt/yt/core/actions/public.h>

#include <yt/yt/core/rpc/service.h>

#include <yt/yt/core/profiling/public.h>

namespace NYT::NChaosCache {

////////////////////////////////////////////////////////////////////////////////

struct IChaosCacheService
    : public virtual NRpc::IService
{
    virtual void Reconfigure(const NChaosClient::TChaosLeasePingsBatcherConfigPtr& config) = 0;
};

DEFINE_REFCOUNTED_TYPE(IChaosCacheService)

IChaosCacheServicePtr CreateChaosCacheService(
    NChaosCache::TChaosCacheConfigPtr config,
    IInvokerPtr invoker,
    NApi::NNative::IClientPtr client,
    TChaosCachePtr cache,
    NRpc::IAuthenticatorPtr authenticator,
    NProfiling::TProfiler profiler,
    NLogging::TLogger logger);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChaosCache
