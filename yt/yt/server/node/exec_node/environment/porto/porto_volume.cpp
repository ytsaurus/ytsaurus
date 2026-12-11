#include "layer_location.h"
#include "porto_volume.h"

#include <yt/yt/server/node/exec_node/private.h>
#include <yt/yt/server/node/exec_node/volume_counters.h>

#include <yt/yt/server/lib/nbd/block_device.h>
#include <yt/yt/server/lib/nbd/server.h>

#include <yt/yt/core/concurrency/async_rw_lock.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/library/profiling/sensor.h>

namespace NYT::NExecNode {

using namespace NConcurrency;
using namespace NProfiling;
using namespace NLogging;
using namespace NNbd;

////////////////////////////////////////////////////////////////////////////////

TPortoVolumeBase::TPortoVolumeBase(
    TTagSet tagSet,
    TVolumeMeta volumeMeta,
    TLayerLocationPtr layerLocation)
    : TagSet_(std::move(tagSet))
    , VolumeMeta_(std::move(volumeMeta))
    , LayerLocation_(std::move(layerLocation))
{ }

const TVolumeId& TPortoVolumeBase::GetId() const
{
    return VolumeMeta_.Id;
}

const std::string& TPortoVolumeBase::GetPath() const
{
    return VolumeMeta_.MountPath;
}

std::vector<std::string> TPortoVolumeBase::GetMountPaths() const
{
    return {GetPath()};
}

TFuture<void> TPortoVolumeBase::Link(
    TGuid tag,
    const std::string& target)
{
    return TAsyncLockWriterGuard::Acquire(&Lock_)
        .AsUnique().Apply(BIND([tag, target, this, this_ = MakeStrong(this)] (
            TIntrusivePtr<TAsyncReaderWriterLockGuard<TAsyncLockWriterTraits>>&& guard)
        {
            // Targets_ is protected with guard.
            Y_UNUSED(guard);

            const auto& Logger = ExecNodeLogger();

            YT_TLOG_DEBUG("Starting linking volume")
                .With("Tag", tag)
                .With("Target", target)
                .With("VolumePath", GetPath());

            Targets_.push_back(target);

            auto source = GetPath();
            return LayerLocation_->LinkVolume(tag, source, target);
        }))
        .ToUncancelable();
}

TFuture<void> TPortoVolumeBase::Unlink()
{
    return TAsyncLockWriterGuard::Acquire(&Lock_)
        .AsUnique()
        .Apply(BIND([this, this_ = MakeStrong(this)] (
            TIntrusivePtr<TAsyncReaderWriterLockGuard<TAsyncLockWriterTraits>>&& guard)
        {
            // Targets_ is protected with guard.
            Y_UNUSED(guard);

            const auto& Logger = ExecNodeLogger();

            YT_TLOG_DEBUG("Starting unlinking volume")
                .With("Targets", Targets_)
                .With("VolumePath", GetPath());

            auto targets = std::move(Targets_);
            Targets_.clear();

            auto source = GetPath();
            return UnlinkTargets(LayerLocation_, source, targets);
        }));
}

TFuture<void> TPortoVolumeBase::Remove()
{
    if (!RemovalRequested_.exchange(true)) {
        TAsyncLockWriterGuard::Acquire(&Lock_).AsUnique().Subscribe(BIND(
            [
                removalCallback = RemoveCallback_,
                removePromise = RemovePromise_,
                targets = Targets_,
                volumeId = VolumeMeta_.Id,
                volumePath = VolumeMeta_.MountPath
            ] (TErrorOr<TIntrusivePtr<TAsyncReaderWriterLockGuard<TAsyncLockWriterTraits>>>&& guardOrError) mutable {
                auto Logger = ExecNodeLogger()
                    .WithTag("VolumePath", volumePath);

                YT_TLOG_FATAL_UNLESS(guardOrError.IsOK(), "Failed to acquire lock")
                    .With(guardOrError);

                auto guard = std::move(guardOrError.Value());
                auto removeFuture = removalCallback(targets).Apply(BIND(
                    [guard = std::move(guard), Logger, volumeId, volumePath] (const TError& error) {
                        if (error.IsOK()) {
                            return error;
                        }
                        auto contextualError = TError("Failed to remove Porto volume")
                            .With("porto_volume_id", volumeId)
                            .With("volume_path", volumePath)
                            .With(error);
                        YT_TLOG_ERROR("Failed to remove volume")
                            .With(contextualError);
                        return contextualError;
                    }));
                removePromise.SetFrom(removeFuture);
            }));
    }

    return RemovePromise_;
}

bool TPortoVolumeBase::IsCached() const
{
    return false;
}

TFuture<void> TPortoVolumeBase::DoRemoveVolumeCommon(
    const std::string& volumeType,
    TTagSet tagSet,
    TLayerLocationPtr location,
    TVolumeMeta volumeMeta,
    TCallback<TFuture<void>(const TLogger&)> postRemovalCleanup)
{
    TEventTimerGuard volumeRemoveTimeGuard(
        TVolumeProfilerCounters::Get()->GetTimer(tagSet, "/remove_time"));

    const auto& volumeId = volumeMeta.Id;
    const auto& volumePath = volumeMeta.MountPath;

    auto Logger = ExecNodeLogger()
        .WithTag("VolumeType", volumeType)
        .WithTag("VolumeId", volumeId)
        .WithTag("VolumePath", volumePath)
        .WithTag("PortoPlacePath", volumeMeta.PortoPlacePath);

    YT_TLOG_DEBUG("Removing volume");

    return location->RemoveVolume(tagSet, volumeId, std::move(volumeMeta.PortoPlacePath))
        .Apply(BIND(
            [
                Logger,
                cleanup = std::move(postRemovalCleanup),
                volumeRemoveTimeGuard = std::move(volumeRemoveTimeGuard)
            ] (const TError& error) {
                if (!error.IsOK()) {
                    YT_TLOG_WARNING("Failed to remove volume")
                        .With(error);
                } else {
                    YT_TLOG_DEBUG("Removed volume");
                }

                // Perform post-removal cleanup if provided (e.g., device finalization, overlay cleanup)
                auto cleanupFuture = cleanup ? cleanup(Logger) : OKFuture;
                return cleanupFuture.Apply(BIND([error] (const TError& cleanupError) {
                    return error.IsOK() ? cleanupError : error.With(cleanupError);
                }));
            }))
        .ToUncancelable();
}

void TPortoVolumeBase::SetRemoveCallback(TCallback<TFuture<void>()> callback)
{
    // Unlink targets prior to removing volume.
    RemoveCallback_ = BIND(
        [
            location = LayerLocation_,
            volumePath = ToString(VolumeMeta_.MountPath),
            callback = std::move(callback)
        ] (const std::vector<std::string>& targets) {
            return UnlinkTargets(location, volumePath, targets)
                .AsUnique().Apply(BIND([volumePath, callback = std::move(callback)] (TError&& error) {
                    auto Logger = ExecNodeLogger()
                        .WithTag("VolumePath", volumePath);

                    if (!error.IsOK()) {
                        YT_TLOG_WARNING("Failed to unlink targets")
                            .With(error);
                    } else {
                        YT_TLOG_DEBUG("Unlinked targets");
                    }
                    // Now remove the actual volume.
                    return callback().Apply(BIND([unlinkError = std::move(error)] (const TError& removalError) {
                        return unlinkError.IsOK() ? removalError : unlinkError.With(removalError);
                    }));
                }));
        });
}

TFuture<void> TPortoVolumeBase::UnlinkTargets(TLayerLocationPtr location, const std::string& source, const std::vector<std::string>& targets)
{
    auto Logger = ExecNodeLogger()
        .WithTag("VolumePath", source);

    YT_TLOG_DEBUG("Unlinking targets")
        .With("Targets", targets);

    if (targets.empty()) {
        return OKFuture;
    }

    std::vector<TFuture<void>> futures;
    futures.reserve(targets.size());
    for (const auto& target : targets) {
        futures.push_back(location->UnlinkVolume(source, target));
    }

    return AllSet(std::move(futures))
        .Apply(BIND([] (const std::vector<TError>& errors) {
            for (const auto& error : errors) {
                if (!error.IsOK()) {
                    return MakeFuture<void>(TError("Failed to unlink volume targets")
                        .With(errors));
                }
            }
            return OKFuture;
        }))
        .ToUncancelable();
}

////////////////////////////////////////////////////////////////////////////////

TSquashFSVolume::TSquashFSVolume(
    TTagSet tagSet,
    TVolumeMeta volumeMeta,
    IVolumeArtifactPtr artifact,
    TLayerLocationPtr location,
    const TArtifactKey& artifactKey)
    : TCachedVolume(
        std::move(tagSet),
        std::move(volumeMeta),
        std::move(location),
        artifactKey)
    , Artifact_(std::move(artifact))
{
    SetRemoveCallback(BIND_NO_PROPAGATE(
        &TSquashFSVolume::DoRemove,
        TagSet_,
        LayerLocation_,
        VolumeMeta_));
}

TSquashFSVolume::~TSquashFSVolume()
{
    YT_UNUSED_FUTURE(Remove());
}

TFuture<void> TSquashFSVolume::DoRemove(
    TTagSet tagSet,
    TLayerLocationPtr location,
    TVolumeMeta volumeMeta)
{
    return DoRemoveVolumeCommon(
        "SquashFS",
        std::move(tagSet),
        std::move(location),
        std::move(volumeMeta));
}

////////////////////////////////////////////////////////////////////////////////

TRWNbdVolume::TRWNbdVolume(
    TTagSet tagSet,
    TVolumeMeta volumeMeta,
    TLayerLocationPtr layerLocation,
    std::string nbdDeviceId,
    INbdServerPtr nbdServer)
    : TPortoVolumeBase(
        std::move(tagSet),
        std::move(volumeMeta),
        std::move(layerLocation))
    , NbdDeviceId_(std::move(nbdDeviceId))
    , NbdServer_(std::move(nbdServer))
{
    SetRemoveCallback(BIND_NO_PROPAGATE(
        &TRWNbdVolume::DoRemove,
        TagSet_,
        LayerLocation_,
        VolumeMeta_,
        NbdDeviceId_,
        NbdServer_));
}

TRWNbdVolume::~TRWNbdVolume()
{
    YT_UNUSED_FUTURE(Remove());
}

TFuture<void> TRWNbdVolume::DoRemove(
    TTagSet tagSet,
    TLayerLocationPtr location,
    TVolumeMeta volumeMeta,
    std::string nbdDeviceId,
    INbdServerPtr nbdServer)
{
    // First, unregister device. At this point device is removed from NBD
    // server but it remains in existing device connections.
    auto device = nbdServer->TryUnregisterDevice(nbdDeviceId);

    // Second, flush device.
    auto flushFuture = OKFuture;
    if (device) {
        flushFuture = device->Flush();
    }

    // Fourth, finalize device after volume removal.
    auto postRemovalCleanup = BIND_NO_PROPAGATE(
        [device = std::move(device)] (const TLogger& Logger) -> TFuture<void> {
            if (device) {
                YT_TLOG_DEBUG("Finalizing RW NBD device");
                return device->Finalize();
            } else {
                YT_TLOG_WARNING("Failed to finalize device; unknown device");
                return OKFuture;
            }
        })
        .AsyncVia(nbdServer->GetInvoker());

    // Third, remove volume. At this point NBD_CMD_DISK is processed and all device connections are terminated.
    return flushFuture
        .Apply(BIND(
            &TRWNbdVolume::DoRemoveVolumeCommon,
            "RW NBD",
            std::move(tagSet),
            std::move(location),
            std::move(volumeMeta),
            std::move(postRemovalCleanup)));
}

////////////////////////////////////////////////////////////////////////////////

TRONbdVolume::TRONbdVolume(
    TTagSet tagSet,
    TVolumeMeta volumeMeta,
    TLayerLocationPtr layerLocation,
    std::string nbdDeviceId,
    INbdServerPtr nbdServer)
    : TCachedVolume(
        std::move(tagSet),
        std::move(volumeMeta),
        std::move(layerLocation),
        nbdDeviceId)
    , NbdDeviceId_(std::move(nbdDeviceId))
    , NbdServer_(std::move(nbdServer))
{
    SetRemoveCallback(BIND_NO_PROPAGATE(
        &TRONbdVolume::DoRemove,
        TagSet_,
        LayerLocation_,
        VolumeMeta_,
        NbdDeviceId_,
        NbdServer_));
}

TRONbdVolume::~TRONbdVolume()
{
    YT_UNUSED_FUTURE(Remove());
}

TFuture<void> TRONbdVolume::DoRemove(
    TTagSet tagSet,
    TLayerLocationPtr location,
    TVolumeMeta volumeMeta,
    std::string nbdDeviceId,
    INbdServerPtr nbdServer)
{
    // First, unregister device. At this point device is removed from NBD
    // server but it remains in existing device connections.
    auto device = nbdServer->TryUnregisterDevice(nbdDeviceId);

    // Second, flush device.
    auto flushFuture = OKFuture;
    if (device) {
        flushFuture = device->Flush();
    }

    // Fourth, finalize device after volume removal.
    auto postRemovalCleanup = BIND_NO_PROPAGATE(
        [device = std::move(device)] (const TLogger& Logger) -> TFuture<void> {
            if (device) {
                YT_TLOG_DEBUG("Finalizing RO NBD device");
                return device->Finalize();
            } else {
                YT_TLOG_WARNING("Failed to finalize device; unknown device");
                return OKFuture;
            }
        })
        .AsyncVia(nbdServer->GetInvoker());

    // Third, remove volume. At this point NBD_CMD_DISK is processed and all device connections are terminated.
    return flushFuture
        .Apply(BIND(
            &TRWNbdVolume::DoRemoveVolumeCommon,
            "RO NBD",
            std::move(tagSet),
            std::move(location),
            std::move(volumeMeta),
            std::move(postRemovalCleanup)));
}

////////////////////////////////////////////////////////////////////////////////

TOverlayVolume::TOverlayVolume(
    TTagSet tagSet,
    TVolumeMeta volumeMeta,
    TLayerLocationPtr location,
    std::vector<TOverlayData> overlayDataArray,
    IVolumePtr volumeForUpperLayer)
    : TPortoVolumeBase(
        std::move(tagSet),
        std::move(volumeMeta),
        std::move(location))
    , OverlayDataArray_(std::move(overlayDataArray))
    , VolumeForUpperLayer_(std::move(volumeForUpperLayer))
{
    SetRemoveCallback(BIND_NO_PROPAGATE(
        &TOverlayVolume::DoRemove,
        TagSet_,
        LayerLocation_,
        VolumeMeta_,
        OverlayDataArray_,
        VolumeForUpperLayer_));
}

TOverlayVolume::~TOverlayVolume()
{
    YT_UNUSED_FUTURE(Remove());
}

std::vector<std::string> TOverlayVolume::GetMountPaths() const
{
    auto paths = VolumeForUpperLayer_ ? VolumeForUpperLayer_->GetMountPaths() : std::vector<std::string>{};
    paths.push_back(GetPath());
    return paths;
}

TFuture<void> TOverlayVolume::DoRemove(
    TTagSet tagSet,
    TLayerLocationPtr location,
    TVolumeMeta volumeMeta,
    std::vector<TOverlayData> overlayDataArray,
    IVolumePtr volumeForUpperLayer)
{
    // At first remove overlay volume, then remove constituent volumes and layers.
    auto postRemovalCleanup = BIND_NO_PROPAGATE([
            overlayDataArray = std::move(overlayDataArray),
            volumeForUpperLayer = std::move(volumeForUpperLayer)
        ] (const TLogger&) mutable -> TFuture<void> {
            std::vector<TFuture<void>> futures;
            futures.reserve(overlayDataArray.size());
            for (auto& overlayData : overlayDataArray) {
                futures.push_back(overlayData.Remove());
            }

            if (volumeForUpperLayer) {
                futures.push_back(volumeForUpperLayer->Remove());
            }

            return AllSet(std::move(futures))
                .Apply(BIND([] (const std::vector<TError>& errors) {
                    for (const auto& error : errors) {
                        if (!error.IsOK()) {
                            return MakeFuture<void>(TError("Failed to remove overlay dependencies")
                                .With(errors));
                        }
                    }
                    return OKFuture;
                }))
                .ToUncancelable();
        }
    );

    return DoRemoveVolumeCommon(
        "Overlay",
        std::move(tagSet),
        std::move(location),
        std::move(volumeMeta),
        std::move(postRemovalCleanup));
}

////////////////////////////////////////////////////////////////////////////////

TTmpfsVolume::TTmpfsVolume(
    TTagSet tagSet,
    TVolumeMeta volumeMeta,
    TLayerLocationPtr location)
    : TPortoVolumeBase(
        std::move(tagSet),
        std::move(volumeMeta),
        std::move(location))
{
    SetRemoveCallback(BIND_NO_PROPAGATE(
        &TTmpfsVolume::DoRemove,
        TagSet_,
        LayerLocation_,
        VolumeMeta_));
}

TTmpfsVolume::~TTmpfsVolume()
{
    YT_UNUSED_FUTURE(Remove());
}

TFuture<void> TTmpfsVolume::DoRemove(
    TTagSet tagSet,
    TLayerLocationPtr location,
    TVolumeMeta volumeMeta)
{
    return DoRemoveVolumeCommon(
        "Tmpfs",
        std::move(tagSet),
        std::move(location),
        std::move(volumeMeta));
}

////////////////////////////////////////////////////////////////////////////////

TLoopVolume::TLoopVolume(
    TTagSet tagSet,
    TVolumeMeta volumeMeta,
    TLayerLocationPtr location)
    : TPortoVolumeBase(
        std::move(tagSet),
        std::move(volumeMeta),
        std::move(location))
{
    SetRemoveCallback(BIND_NO_PROPAGATE(
        &TLoopVolume::DoRemove,
        TagSet_,
        LayerLocation_,
        VolumeMeta_));
}

TLoopVolume::~TLoopVolume()
{
    YT_UNUSED_FUTURE(Remove());
}

TFuture<void> TLoopVolume::DoRemove(
    TTagSet tagSet,
    TLayerLocationPtr location,
    TVolumeMeta volumeMeta)
{
    return DoRemoveVolumeCommon(
        "Loop",
        std::move(tagSet),
        std::move(location),
        std::move(volumeMeta));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NExecNode
