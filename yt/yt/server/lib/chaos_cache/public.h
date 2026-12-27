#pragma once

#include <library/cpp/yt/memory/intrusive_ptr.h>

namespace NYT::NChaosCache {

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TChaosCache)
DECLARE_REFCOUNTED_STRUCT(TChaosCacheConfig)
DECLARE_REFCOUNTED_STRUCT(TChaosCacheServiceDynamicConfig)
DECLARE_REFCOUNTED_STRUCT(IChaosCacheService)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChaosCache
