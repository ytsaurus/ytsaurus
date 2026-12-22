#include "job_fs_secretary.h"

#include <yt/yt/core/misc/collection_helpers.h>

#include <algorithm>

namespace NYT::NExecNode {

////////////////////////////////////////////////////////////////////////////////

namespace {

const std::string& GetSidecarRootVolumeId(
    const std::string& sidecarName,
    const std::vector<TVolumeMountPtr>& volumeMounts)
{
    auto rootMountIt = std::ranges::find_if(volumeMounts, [] (const auto& volumeMount) {
        return volumeMount->MountPath == TAbsoluteNormalizedPath("/");
    });
    if (rootMountIt == volumeMounts.end()) {
        THROW_ERROR_EXCEPTION(
            NExecNode::EErrorCode::InvalidRootVolumeConfiguration,
            "Sidecar %Qv must have a root volume",
            sidecarName);
    }
    return (*rootMountIt)->VolumeId;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void TPortoJobFSSecretary::OnNewJobStarted(TJobId jobId)
{
    YT_VERIFY(UnfinishedRootVolumes_.empty());
    YT_VERIFY(UnfinishedNonRootVolumes_.empty());
    TJobFSSecretary::OnNewJobStarted(jobId);
}

void TPortoJobFSSecretary::AddPreparedLayers(TPreparedLayers layers)
{
    const auto& Logger = GetLogger();
    YT_TLOG_DEBUG("Adding prepared layers")
        .With("NewLayerCount", size(layers.ArtifactKeyToOverlayData))
        .With("ExistingLayerCount", size(PreparedLayers_.ArtifactKeyToOverlayData));

    for (auto& [key, overlayData] : layers.ArtifactKeyToOverlayData) {
        EmplaceOrCrash(
            PreparedLayers_.ArtifactKeyToOverlayData,
            std::move(key),
            std::move(overlayData));
    }
}

bool TPortoJobFSSecretary::HasPreparedLayer(const TArtifactKey& key) const
{
    return PreparedLayers_.ArtifactKeyToOverlayData.contains(key);
}

std::vector<TOverlayData> TPortoJobFSSecretary::GetPreparedOverlayData(const TBaseVolumeParams& params) const
{
    std::vector<TOverlayData> overlayDataArray;
    overlayDataArray.reserve(size(params.LayerArtifactKeys.GetAll()));
    for (const auto& key : params.LayerArtifactKeys.GetAll()) {
        overlayDataArray.push_back(GetOrCrash(PreparedLayers_.ArtifactKeyToOverlayData, key));
    }

    auto jobRootVolumeParams = GetJobRootVolumeParams();
    const auto& virtualSandboxOptions = GetVirtualSandboxOptions();
    if (jobRootVolumeParams &&
        &params == jobRootVolumeParams.Get() &&
        virtualSandboxOptions)
    {
        overlayDataArray.push_back(GetOrCrash(
            PreparedLayers_.ArtifactKeyToOverlayData,
            virtualSandboxOptions->ArtifactKey));
    }
    return overlayDataArray;
}

void TPortoJobFSSecretary::RegisterUnfinishedRootVolume(const TVolumeResultPtr& volume)
{
    YT_VERIFY(volume->Volume && !GetRootVolumes().contains(volume->VolumeId));
    EmplaceOrCrash(UnfinishedRootVolumes_, volume->VolumeId, volume);
}

void TPortoJobFSSecretary::RegisterUnfinishedNonRootVolume(const TVolumeResultPtr& volume)
{
    YT_VERIFY(volume->Volume && !GetNonRootVolumes().contains(volume->VolumeId));
    EmplaceOrCrash(UnfinishedNonRootVolumes_, volume->VolumeId, volume);
}

void TPortoJobFSSecretary::MarkRootVolumeReady(const std::string& volumeId)
{
    SetRootVolume(GetOrCrash(UnfinishedRootVolumes_, volumeId));
    EraseOrCrash(UnfinishedRootVolumes_, volumeId);
}

void TPortoJobFSSecretary::MarkNonRootVolumeReady(const std::string& volumeId)
{
    SetNonRootVolume(GetOrCrash(UnfinishedNonRootVolumes_, volumeId));
    EraseOrCrash(UnfinishedNonRootVolumes_, volumeId);
}

THashMap<std::string, TVolumeResultPtr> TPortoJobFSSecretary::ReleaseUnfinishedRootVolumes()
{
    return std::exchange(UnfinishedRootVolumes_, {});
}

THashMap<std::string, TVolumeResultPtr> TPortoJobFSSecretary::ReleaseUnfinishedNonRootVolumes()
{
    return std::exchange(UnfinishedNonRootVolumes_, {});
}

THashSet<std::string> TPortoJobFSSecretary::GetOwnedVolumePaths() const
{
    THashSet<std::string> paths;
    auto addMountPaths = [&] (const IVolumePtr& volume) {
        for (const auto& path : volume->GetMountPaths()) {
            paths.insert(path);
        }
    };
    if (const auto& volume = GetGpuCheckVolume()) {
        addMountPaths(volume);
    }
    for (const auto* collection : {&GetRootVolumes(), &UnfinishedRootVolumes_, &GetNonRootVolumes(), &UnfinishedNonRootVolumes_}) {
        for (const auto& [_, result] : *collection) {
            addMountPaths(result->Volume);
        }
    }
    return paths;
}

THashMap<std::string, std::string> TPortoJobFSSecretary::GetSidecarRootPaths() const
{
    THashMap<std::string, std::string> result;
    for (const auto& [sidecarName, volumeMounts] : GetSidecarsVolumeMounts()) {
        const auto& volume = GetRootVolume(GetSidecarRootVolumeId(sidecarName, volumeMounts));
        YT_VERIFY(volume);
        EmplaceOrCrash(result, sidecarName, volume->GetPath());
    }
    return result;
}

void TPortoJobFSSecretary::ReleaseWorkspaceResources()
{
    const auto& Logger = GetLogger();
    YT_TLOG_DEBUG("Releasing prepared layers")
        .With("LayerCount", size(PreparedLayers_.ArtifactKeyToOverlayData));
    PreparedLayers_ = {};
}

void TPortoJobFSSecretary::ConfigureVolumes(
    TNonNullPtr<TJobFSDescription> description,
    const NControllerAgent::NProto::TUserJobSpec* userJobSpec,
    int userId)
{
    TJobFSSecretary::ConfigureVolumes(description, userJobSpec, userId);
    if (!userJobSpec || userJobSpec->sidecars().empty()) {
        return;
    }

    using TProtoVolume = NControllerAgent::NProto::TVolume;
    const auto& jobRoot = description->JobRootVolumeParams;
    const std::string* referenceRootId = jobRoot ? &jobRoot->VolumeId : nullptr;
    for (const auto& [sidecarName, volumeMounts] : description->SidecarsVolumeMounts) {
        const auto& rootId = GetSidecarRootVolumeId(sidecarName, volumeMounts);
        const auto& volume = GetOrCrash(userJobSpec->volumes(), rootId);
        if (volume.layers().empty()) {
            THROW_ERROR_EXCEPTION(
                NExecNode::EErrorCode::UserJobWithoutLayers,
                "Root volume %Qv for sidecar %Qv must have at least one layer",
                rootId,
                sidecarName);
        }

        if (!referenceRootId) {
            referenceRootId = &rootId;
            continue;
        }

        const auto& referenceVolume = GetOrCrash(userJobSpec->volumes(), *referenceRootId);
        bool referenceHasLimit = referenceVolume.disk_request_case() != TProtoVolume::DISK_REQUEST_NOT_SET;
        bool sidecarHasLimit = volume.disk_request_case() != TProtoVolume::DISK_REQUEST_NOT_SET;
        if (sidecarHasLimit != referenceHasLimit) {
            THROW_ERROR_EXCEPTION(
                NExecNode::EErrorCode::InvalidRootVolumeConfiguration,
                "Job and sidecar root volumes must either all have disk space limits or all be unlimited")
                .With(jobRoot ? "job_root_volume_id" : "other_sidecar_root_volume_id", *referenceRootId)
                .With("sidecar_root_volume_id", rootId)
                .With("sidecar_name", sidecarName);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NExecNode
