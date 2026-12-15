#ifndef VOLUME_CACHE_INL_H_
#error "Direct inclusion of this file is not allowed, include volume_cache.h"
// For the sake of sane code completion.
#include "volume_cache.h"
#endif

#include "layer_location.h"

#include <yt/yt/server/node/exec_node/private.h>

#include <yt/yt/core/logging/log.h>

namespace NYT::NExecNode {

////////////////////////////////////////////////////////////////////////////////

template <class TKey, class TValue>
TAsyncMapBase<TKey, TValue>::TAsyncMapBase(const NProfiling::TProfiler& profiler)
    : TBase(TSlruCacheConfig::CreateWithCapacity(0, /*shardCount*/ 1), profiler)
{ }

template <class TKey, class TValue>
i64 TAsyncMapBase<TKey, TValue>::GetWeight(const typename TBase::TValuePtr& /*value*/) const
{
    return 2;
}

////////////////////////////////////////////////////////////////////////////////

template <typename TKey>
TVolumeCacheBase<TKey>::TVolumeCacheBase(
    const NProfiling::TProfiler& profiler,
    IBootstrap* const bootstrap,
    std::vector<TLayerLocationPtr> layerLocations)
    : TAsyncMapBase<TKey, TCachedVolume<TKey>>(profiler)
    , Bootstrap_(bootstrap)
    , LayerLocations_(std::move(layerLocations))
{ }

template <typename TKey>
bool TVolumeCacheBase<TKey>::IsEnabled() const
{
    for (const auto& location : LayerLocations_) {
        if (location->IsEnabled()) {
            return true;
        }
    }

    return false;
}

template <typename TKey>
TLayerLocationPtr TVolumeCacheBase<TKey>::PickVolumeLocation()
{
    return PickLocation(LayerLocations_, [] (const TLayerLocationPtr& candidate, const TLayerLocationPtr& current) {
        return candidate->GetVolumeCount() < current->GetVolumeCount();
    }).ValueOrThrow();
}

template <typename TKey>
void TVolumeCacheBase<TKey>::OnAdded(const TIntrusivePtr<TCachedVolume<TKey>>& volume)
{
    const auto Logger = ExecNodeLogger;
    YT_TLOG_DEBUG("Volume added to cache")
        .With("VolumeId", volume->GetId());
}

template <typename TKey>
void TVolumeCacheBase<TKey>::OnRemoved(const TIntrusivePtr<TCachedVolume<TKey>>& volume)
{
    const auto Logger = ExecNodeLogger;
    YT_TLOG_DEBUG("Volume removed from cache")
        .With("VolumeId", volume->GetId());
}

template <typename TKey>
void TVolumeCacheBase<TKey>::OnWeightUpdated(i64 weightDelta)
{
    const auto Logger = ExecNodeLogger;
    YT_TLOG_DEBUG("Volume cache total weight updated")
        .With("WeightDelta", weightDelta);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NExecNode
