#pragma once

#include "public.h"

#include <yt/yt/client/chaos_client/public.h>

#include <yt/yt/ytlib/api/native/public.h>

#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/logging/public.h>

#include <yt/yt/core/profiling/public.h>

#include <library/cpp/yt/memory/ref_counted.h>

namespace NYT::NChaosClient {

////////////////////////////////////////////////////////////////////////////////

struct IChaosLeasePingsBatcher
    : public virtual TRefCounted
{
    virtual TFuture<void> AddPing(TChaosLeaseId chaosLeaseId, bool pingAncestors) = 0;

    virtual void Start() = 0;
    virtual void Stop() = 0;

    virtual void Reconfigure(const TChaosLeasePingsBatcherConfigPtr& config) = 0;
};

DEFINE_REFCOUNTED_TYPE(IChaosLeasePingsBatcher)

IChaosLeasePingsBatcherPtr CreateChaosLeasePingsBatcher(
    const TChaosLeasePingsBatcherConfigPtr& config,
    NApi::NNative::IConnectionPtr connection,
    IInvokerPtr invoker,
    NProfiling::TProfiler profiler,
    NLogging::TLogger logger);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChaosClient
