#include "job_fs_secretary.h"

#include "job_environment.h"

#include "bootstrap.h"
#include "gpu_manager.h"
#include "helpers.h"
#include "preparation_options.h"

#include <yt/yt/server/node/cluster_node/config.h>

#include <yt/yt/server/lib/exec_node/config.h>

#include <yt/yt/ytlib/chunk_client/data_source.h>

#include <yt/yt/ytlib/scheduler/config.h>

#include <yt/yt/core/misc/protobuf_helpers.h>
#include <yt/yt/core/misc/fs.h>
#include <yt/yt/core/misc/sync_cache.h>

#include <library/cpp/yt/misc/range_helpers.h>

namespace NYT::NExecNode {

using namespace NChunkClient;
using namespace NControllerAgent;
using namespace NControllerAgent::NProto;

////////////////////////////////////////////////////////////////////////////////

namespace {

std::string MakeNbdDeviceId(TJobId jobId, int nbdDeviceIndex)
{
    auto nbdDeviceId = jobId.Underlying();
    nbdDeviceId.Parts32[0] = nbdDeviceIndex;
    return ToString(nbdDeviceId);
}

// A global cache mapping TArtifactKey to a stable NBD device id (eviction is acceptable).
constexpr i64 NbdDeviceIdCacheMaxSize = 100'000;
TSimpleLruCache<TArtifactKey, std::string> NbdDeviceIdCache(NbdDeviceIdCacheMaxSize);
YT_DECLARE_SPIN_LOCK(TSpinLock, NbdDeviceIdCacheLock);

std::string GetOrCreateNbdDeviceId(const TArtifactKey& artifactKey)
{
    auto guard = Guard(NbdDeviceIdCacheLock);
    auto* deviceId = NbdDeviceIdCache.Find(artifactKey);
    if (!deviceId) {
        deviceId = NbdDeviceIdCache.Insert(artifactKey, ToString(TGuid::Create()));
    }
    return *deviceId;
}

TError CheckArtifacts(
    const std::vector<TArtifactDescription>& baseline,
    const std::vector<TArtifactDescription>& current)
{
    if (baseline.size() != current.size()) {
        return TError("Job spec artifacts count differs from the first job in this allocation")
            .With("baseline_count", baseline.size())
            .With("current_count", current.size());
    }
    for (int i = 0; i < ssize(current); ++i) {
        if (!baseline[i].IsStaticDescriptionEqualTo(current[i])) {
            return TError("Job spec artifacts differ from the first job in this allocation")
                .With("artifact_index", i)
                .With("baseline", ToStringViaBuilder(baseline[i].Key))
                .With("current", ToStringViaBuilder(current[i].Key));
        }
    }
    return {};
}

TError CheckDockerImage(
    const std::optional<std::string>& baseline,
    const std::optional<std::string>& current)
{
    if (baseline != current) {
        return TError("Job spec docker image differs from the first job in this allocation")
            .With("baseline", baseline)
            .With("current", current);
    }
    return {};
}

TError CheckGpuVolume(
    const TBaseVolumeParamsPtr& baseline,
    const TBaseVolumeParamsPtr& current)
{
    if (!baseline && !current) {
        return {};
    }

    if (!(baseline && current) || !baseline->IsStaticDescriptionEqualTo(*current)) {
        return TError("Job spec check gpu volume differs from the first job in this allocation")
            .With("baseline", ToStringViaBuilder(baseline))
            .With("current", ToStringViaBuilder(current));
    }
    return {};
}

TError CheckVolumeParams(
    const std::vector<TBaseVolumeParamsPtr>& baseline,
    const std::vector<TBaseVolumeParamsPtr>& current)
{
    if (baseline.size() != current.size()) {
        return TError("Job spec volume params count differs from the first job in this allocation")
            .With("baseline_count", baseline.size())
            .With("current_count", current.size());
    }

    // Sort volumes by VolumeId for comparison since protobuf map iteration order is not guaranteed.
    auto sortByVolumeId = [] (const TBaseVolumeParamsPtr& a, const TBaseVolumeParamsPtr& b) {
        return a->VolumeId < b->VolumeId;
    };

    auto sortedBaseline = baseline;
    auto sortedCurrent = current;
    std::sort(sortedBaseline.begin(), sortedBaseline.end(), sortByVolumeId);
    std::sort(sortedCurrent.begin(), sortedCurrent.end(), sortByVolumeId);

    for (int i = 0; i < ssize(sortedCurrent); ++i) {
        if (!sortedBaseline[i]->IsStaticDescriptionEqualTo(*sortedCurrent[i])) {
            return TError("Job spec volume params differ from the first job in this allocation")
                .With("volume_index", i)
                .With("baseline", ToStringViaBuilder(sortedBaseline[i]))
                .With("current", ToStringViaBuilder(sortedCurrent[i]));
        }
    }
    return {};
}

TError CheckJobVolumeMounts(
    const std::vector<TVolumeMountPtr>& baseline,
    const std::vector<TVolumeMountPtr>& current)
{
    if (baseline.size() != current.size()) {
        return TError("Job spec job volume mounts count differs from the first job in this allocation")
            .With("baseline_count", baseline.size())
            .With("current_count", current.size());
    }
    for (int i = 0; i < ssize(current); ++i) {
        if (*baseline[i] != *current[i]) {
            return TError("Job spec job volume mounts differ from the first job in this allocation")
                .With("mount_index", i)
                .With("baseline", baseline[i])
                .With("current", current[i]);
        }
    }
    return {};
}

TError CheckSidecarsVolumeMounts(
    const THashMap<std::string, std::vector<TVolumeMountPtr>>& baseline,
    const THashMap<std::string, std::vector<TVolumeMountPtr>>& current)
{
    if (baseline.size() != current.size()) {
        return TError("Job spec sidecar volume mounts count differs from the first job in this allocation")
            .With("baseline_count", baseline.size())
            .With("current_count", current.size());
    }

    for (const auto& [baselineSidecarName, baselineSidecarMounts] : baseline) {
        auto it = current.find(baselineSidecarName);
        if (it == current.end()) {
            return TError("Job spec sidecar volume mounts count differs from the first job in this allocation")
                .With("baseline_count", baseline.size())
                .With("current_count", current.size());
        }
        const auto& currentSidecarMounts = it->second;
        if (baselineSidecarMounts.size() != currentSidecarMounts.size()) {
            return TError("Job spec sidecar volume mounts count differs from the first job in this allocation")
                .With("sidecar_name", baselineSidecarName)
                .With("baseline_count", baselineSidecarMounts.size())
                .With("current_count", currentSidecarMounts.size());
        }
        for (int i = 0; i < ssize(currentSidecarMounts); ++i) {
            if (*baselineSidecarMounts[i] != *currentSidecarMounts[i]) {
                return TError("Job spec sidecar volume mounts differ from the first job in this allocation")
                    .With("mount_index", i)
                    .With("baseline", baselineSidecarMounts[i])
                    .With("current", currentSidecarMounts[i]);
            }
        }
    }
    return {};
}

using TVolumeMap = THashMap<std::string, TVolumeResultPtr>;

TVolumeMap ExtractNonReusableVolumes(
    TNonNullPtr<TVolumeMap> volumes,
    const std::vector<TBaseVolumeParamsPtr>& params,
    TVolumeMap volumesToRelease)
{
    for (auto it = volumes->begin(); it != volumes->end();) {
        auto paramsIt = std::find_if(params.begin(), params.end(), [&] (const auto& volumeParams) {
            return volumeParams->VolumeId == it->first;
        });
        YT_VERIFY(paramsIt != params.end());
        if ((*paramsIt)->AllowReusing) {
            ++it;
        } else {
            EmplaceOrCrash(volumesToRelease, it->first, std::move(it->second));
            volumes->erase(it++);
        }
    }
    return volumesToRelease;
}

void VerifyReusableVolumes(
    const std::vector<TBaseVolumeParamsPtr>& params,
    const TVolumeMap& volumes)
{
    for (const auto& [volumeId, _] : volumes) {
        auto it = std::find_if(params.begin(), params.end(), [&] (const auto& volumeParams) {
            return volumeParams->VolumeId == volumeId;
        });
        YT_VERIFY(it != params.end() && (*it)->AllowReusing);
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TJobFSSecretary::TJobFSSecretary(
    IBootstrap* bootstrap,
    NLogging::TLogger logger)
    : Bootstrap_(bootstrap)
    , BaseLogger_(std::move(logger))
    , Logger(BaseLogger_)
{ }

void TJobFSSecretary::ConfigureFromSpec(
    TJobId jobId,
    const TJobSpecExt& jobSpecExt,
    const TUserJobSpec* userJobSpec,
    int userId,
    bool hasNbdServer,
    bool enableVirtualSandbox,
    bool disableRbindRootVolume,
    bool needGpuLayers)
{
    const bool firstConfiguration = !JobId_;

    OnNewJobStarted(jobId);
    RbindRootVolumeDisabled_ = disableRbindRootVolume;

    {
        // Build description directly into a local struct so the result
        // does not depend on any prior member-variable state.
        auto current = New<TJobFSDescription>();
        ConfigureUserArtifacts(current, userJobSpec);
        ConfigureGpuCheckVolume(current, userJobSpec, userId);
        ConfigureDockerImage(current, userJobSpec);
        ConfigureUdfArtifacts(current, jobSpecExt);
        ConfigureVolumes(current, userJobSpec, userId);

        if (enableVirtualSandbox && hasNbdServer) {
            MarkArtifactsAccessedViaVirtualSandbox(current, userJobSpec);
        }
        MarkArtifactsAccessedViaBind(current);

        ConfigureNbdDeviceIds(current);

        if (!firstConfiguration) {
            VerifyDescriptionMatchesApplied(current);
        }
        ApplyDescription(std::move(current));

        ActualDockerImage_ = Description_->DockerImage;

        if (needGpuLayers && userJobSpec) {
            AddGpuToppingLayersIfNeeded(userJobSpec);
        }
    }

    CheckConfiguration(hasNbdServer);
}

void TJobFSSecretary::VerifyDescriptionMatchesApplied(const TJobFSDescriptionPtr& current) const
{
    auto crashIfFailed = [&] (const TError& error) {
        YT_TLOG_FATAL_UNLESS(error.IsOK(), "Job spec differs from the first job in this allocation")
            .With("CurrentJobId", JobId_)
            .With(error);
    };

    crashIfFailed(CheckArtifacts(Description_->Artifacts, current->Artifacts));
    crashIfFailed(CheckDockerImage(Description_->DockerImage, current->DockerImage));

    crashIfFailed(CheckVolumeParams(Description_->AllRootVolumeParams, current->AllRootVolumeParams));
    crashIfFailed(CheckGpuVolume(Description_->GpuCheckVolumeParams, current->GpuCheckVolumeParams));
    crashIfFailed(CheckVolumeParams(Description_->NonRootVolumeParams, current->NonRootVolumeParams));
    crashIfFailed(CheckJobVolumeMounts(Description_->JobVolumeMounts, current->JobVolumeMounts));
    crashIfFailed(CheckSidecarsVolumeMounts(Description_->SidecarsVolumeMounts, current->SidecarsVolumeMounts));
}

void TJobFSSecretary::ApplyDescription(TJobFSDescriptionPtr&& description)
{
    Description_ = std::move(description);
}

void TJobFSSecretary::CheckConfiguration(bool hasNbdServer) const
{
    auto isNbdVolume = [] (const TBaseVolumeParamsPtr& volumeParams) {
        return volumeParams && volumeParams->VolumeType == EVolumeType::Nbd;
    };
    bool hasNbdVolume = std::any_of(
        Description_->AllRootVolumeParams.begin(),
        Description_->AllRootVolumeParams.end(),
        isNbdVolume);
    if (hasNbdVolume && !hasNbdServer) {
        THROW_ERROR_EXCEPTION(
            NExecNode::EErrorCode::NbdServerDisabledOnNode,
            "NBD server disabled on this node but job requested nbd volume");
    }
}

void TJobFSSecretary::ConfigureUserArtifacts(TNonNullPtr<TJobFSDescription> description, const TUserJobSpec* userJobSpec)
{
    if (!userJobSpec) {
        return;
    }

    for (const auto& descriptor : userJobSpec->files()) {
        description->Artifacts.push_back(TArtifactDescription{
            .SandboxKind = ESandboxKind::User,
            .Name = descriptor.file_name(),
            .Executable = descriptor.executable(),
            .BypassArtifactCache = descriptor.bypass_artifact_cache(),
            .CopyFile = descriptor.copy_file(),
            .Key = TArtifactKey(descriptor),
        });
        EmplaceOrCrash(description->UserArtifactNameToIndex, descriptor.file_name(), description->Artifacts.size() - 1);
    }
}

void TJobFSSecretary::AddGpuToppingLayersIfNeeded(const TUserJobSpec* userJobSpec)
{
    if (!userJobSpec->enable_gpu_layers()) {
        return;
    }

    if (!Description_->JobRootVolumeParams || Description_->JobRootVolumeParams->LayerArtifactKeys.GetAll().empty()) {
        THROW_ERROR_EXCEPTION(
            NExecNode::EErrorCode::GpuJobWithoutLayers,
            "No layers specified for GPU job; at least a base layer is required to use GPU");
    }

    auto toppingLayers = Bootstrap_->GetGpuManager()->GetToppingLayers();

    if (Description_->GpuCheckVolumeParams) {
        Description_->GpuCheckVolumeParams->LayerArtifactKeys.SetVolatileArtifactKeys(toppingLayers);
    }

    for (const auto& volumeParams : Description_->NonRootVolumeParams) {
        if (volumeParams->EnableNodeLayers) {
            volumeParams->LayerArtifactKeys.SetVolatileArtifactKeys(toppingLayers);
        }
    }

    for (const auto& rootVolumeParams : Description_->AllRootVolumeParams) {
        rootVolumeParams->LayerArtifactKeys.SetVolatileArtifactKeys(toppingLayers);
    }
}

void TJobFSSecretary::ConfigureGpuCheckVolume(TNonNullPtr<TJobFSDescription> description, const TUserJobSpec* userJobSpec, int userId)
{
    if (!userJobSpec || userJobSpec->gpu_check_volume_layers().empty()) {
        return;
    }

    description->GpuCheckVolumeParams = New<TLocalDiskVolumeParams>("__gpu", userId);
    std::vector<TArtifactKey> regularGpuVolumeLayerArtifactKeys;
    for (const auto& layerKey : userJobSpec->gpu_check_volume_layers()) {
        regularGpuVolumeLayerArtifactKeys.emplace_back(layerKey);
    }
    description->GpuCheckVolumeParams->LayerArtifactKeys.AddRegularArtifactKeys(std::move(regularGpuVolumeLayerArtifactKeys));
}

void TJobFSSecretary::ConfigureDockerImage(TNonNullPtr<TJobFSDescription> description, const TUserJobSpec* userJobSpec)
{
    if (userJobSpec && userJobSpec->has_docker_image()) {
        description->DockerImage = userJobSpec->docker_image();
    }
}

void TJobFSSecretary::ConfigureUdfArtifacts(TNonNullPtr<TJobFSDescription> description, const TJobSpecExt& jobSpecExt)
{
    if (!jobSpecExt.has_input_query_spec()) {
        return;
    }

    const auto& querySpec = jobSpecExt.input_query_spec();
    for (const auto& function : querySpec.external_functions()) {
        auto key = TArtifactKey(
            EDataSourceType::File,
            function.chunk_specs()
                | RangeTo<std::vector<NChunkClient::NProto::TChunkSpec>>());

        description->Artifacts.push_back(TArtifactDescription{
            .SandboxKind = ESandboxKind::Udf,
            .Name = function.name(),
            .Executable = false,
            .BypassArtifactCache = false,
            .CopyFile = false,
            .Key = key,
        });
    }
}

void TJobFSSecretary::ConfigureNbdDeviceIds(TNonNullPtr<TJobFSDescription> description)
{
    int nbdDeviceCount = 0;
    auto configureLayerDeviceIds = [&] (const TBaseVolumeParamsPtr& volumeParams) {
        if (!volumeParams) {
            return;
        }

        // Mark NBD layers with NBD device ids.
        for (auto& layer : volumeParams->LayerArtifactKeys.GetAll()) {
            if (NYT::FromProto<ELayerAccessMethod>(layer.access_method()) == ELayerAccessMethod::Nbd) {
                auto deviceId = GetOrCreateNbdDeviceId(layer);
                // The same layer may be used by multiple volumes.
                if (NbdDeviceIds_.insert(deviceId).second) {
                    ++nbdDeviceCount;
                }
                layer.set_nbd_device_id(deviceId);
            }
        }
    };
    configureLayerDeviceIds(description->GpuCheckVolumeParams);
    for (const auto& volumeParams : description->AllRootVolumeParams) {
        configureLayerDeviceIds(volumeParams);
    }
    for (const auto& volumeParams : description->NonRootVolumeParams) {
        configureLayerDeviceIds(volumeParams);
    }

    // Mark artifacts that will be accessed via virtual layer and create virtual artifact key.
    if (HasVirtualSandboxArtifacts_) {
        auto virtualArtifactKey = TArtifactKey(
            EDataSourceType::File,
            description->Artifacts
                | std::views::filter(&TArtifactDescription::AccessedViaVirtualSandbox)
                | std::views::transform([] (const auto& artifact) -> const auto& { return artifact.Key.chunk_specs(); })
                | std::views::join
                | RangeTo<std::vector<NChunkClient::NProto::TChunkSpec>>());
        virtualArtifactKey.set_access_method(ToProto(NControllerAgent::ELayerAccessMethod::Nbd));
        virtualArtifactKey.set_filesystem(ToProto(NControllerAgent::ELayerFilesystem::SquashFS));

        for (const auto& artifact : description->Artifacts) {
            if (artifact.AccessedViaVirtualSandbox) {
                // Construct concatenated data source path of the form "path1;path2;path3".
                auto* dataSource = virtualArtifactKey.mutable_data_source();
                if (dataSource->path().empty()) {
                    dataSource->set_path(artifact.Key.data_source().path());
                } else {
                    dataSource->set_path(Format("%v;%v", dataSource->path(), artifact.Key.data_source().path()));
                }
            }
        }

        auto deviceId = GetOrCreateNbdDeviceId(virtualArtifactKey);
        EmplaceOrCrash(NbdDeviceIds_, deviceId);
        virtualArtifactKey.set_nbd_device_id(deviceId);
        ++nbdDeviceCount;

        VirtualSandboxOptions_ = TVirtualSandboxOptions{
            .NbdDeviceId = deviceId,
            .ArtifactKey = std::move(virtualArtifactKey),
        };
    }

    // Create a separate NBD device for each job or sidecar root volume.
    auto configureRootVolumeDeviceId = [&] (const TBaseVolumeParamsPtr& volumeParams) {
        if (!volumeParams || volumeParams->VolumeType != EVolumeType::Nbd) {
            return;
        }

        auto deviceId = MakeNbdDeviceId(JobId_, nbdDeviceCount);
        EmplaceOrCrash(NbdDeviceIds_, deviceId);
        ++nbdDeviceCount;

        StaticPointerCast<TNbdDiskVolumeParams>(volumeParams)->SandboxNbdRootVolumeSpec.DeviceId = std::move(deviceId);
    };
    for (const auto& volumeParams : description->AllRootVolumeParams) {
        configureRootVolumeDeviceId(volumeParams);
    }
}

void TJobFSSecretary::ConfigureVolumes(TNonNullPtr<TJobFSDescription> description, const TUserJobSpec* userJobSpec, int userId)
{
    if (!userJobSpec) {
        return;
    }

    auto environmentCapabilities = Bootstrap_->GetJobEnvironmentCapabilities();
    if (!userJobSpec->sidecars().empty() && !environmentCapabilities.SupportsSidecars) {
        THROW_ERROR_EXCEPTION(
            NExecNode::EErrorCode::LayerUnpackingFailed,
            "Sidecars are not supported in %Qlv job environment",
            Bootstrap_->GetJobEnvironmentType());
    }

    using TProtoVolume = NControllerAgent::NProto::TVolume;

    const auto& jobVolumeMounts = userJobSpec->job_volume_mounts();
    std::optional<std::string_view> jobRootVolumeId;
    bool hasJobRootLayers = false;
    bool hasRequestedMounts = false;
    for (const auto& mount : jobVolumeMounts) {
        if (mount.mount_path() == "/") {
            jobRootVolumeId = mount.volume_id();
            const auto& rootVolume = userJobSpec->volumes().at(mount.volume_id());
            hasJobRootLayers = !rootVolume.layers().empty();
            // The controller can add an empty root mount when the job requests no volumes.
            hasRequestedMounts = jobVolumeMounts.size() > 1 ||
                hasJobRootLayers ||
                rootVolume.disk_request_case() != TProtoVolume::DISK_REQUEST_NOT_SET;
            break;
        }
    }
    // COMPAT(krasovav): root_volume_layers predates job_volume_mounts.
    description->HasJobVolumeRequests = hasRequestedMounts || !userJobSpec->root_volume_layers().empty();

    auto fromProtoVolumeMount = [&] (const TVolumeMountPtr& volumeMount, const NControllerAgent::NProto::TVolumeMount& protoVolumeMount) {
        std::filesystem::path mountPath(std::string(protoVolumeMount.mount_path()));
        if (!mountPath.is_absolute()) {
            if (!hasJobRootLayers) {
                volumeMount->MountPath = NFS::JoinPaths("/sandbox/", mountPath.string());
            } else {
                volumeMount->MountPath = NFS::JoinPaths("/slot/sandbox/", mountPath.string());
            }
        } else {
            volumeMount->MountPath = std::move(mountPath);
        }
        volumeMount->VolumeId = protoVolumeMount.volume_id();
        volumeMount->ReadOnly = protoVolumeMount.read_only();
    };

    description->JobVolumeMounts.reserve(jobVolumeMounts.size());
    for (const auto& protoVolumeMount : jobVolumeMounts) {
        auto volumeMount = New<TVolumeMount>();
        fromProtoVolumeMount(volumeMount, protoVolumeMount);
        description->JobVolumeMounts.push_back(std::move(volumeMount));
    }
    std::sort(description->JobVolumeMounts.begin(), description->JobVolumeMounts.end(), [] (const auto& lhs, const auto& rhs) {
        return lhs->MountPath < rhs->MountPath;
    });

    THashSet<std::string> sidecarRootVolumeIds;
    description->SidecarsVolumeMounts.reserve(userJobSpec->sidecars().size());
    for (const auto& [sidecarName, sidecar] : userJobSpec->sidecars()) {
        if (!environmentCapabilities.SupportsSidecarDockerImages && sidecar.has_docker_image()) {
            THROW_ERROR_EXCEPTION(
                NExecNode::EErrorCode::DockerImagePullingFailed,
                "External sidecar docker image is not supported by the job environment");
        }
        if (!environmentCapabilities.SupportsSidecarVolumeMounts && !sidecar.sidecar_volume_mounts().empty()) {
            THROW_ERROR_EXCEPTION(
                NExecNode::EErrorCode::LayerUnpackingFailed,
                "Sidecar volume mounts are not supported by the job environment");
        }

        auto& sidecarVolumeMounts = description->SidecarsVolumeMounts[sidecarName];
        sidecarVolumeMounts.reserve(sidecar.sidecar_volume_mounts().size());

        for (const auto& protoVolumeMount : sidecar.sidecar_volume_mounts()) {
            auto volumeMount = New<TVolumeMount>();
            fromProtoVolumeMount(volumeMount, protoVolumeMount);
            if (volumeMount->MountPath == TAbsoluteNormalizedPath("/")) {
                sidecarRootVolumeIds.insert(volumeMount->VolumeId);
            }
            sidecarVolumeMounts.push_back(std::move(volumeMount));
        }

        std::sort(sidecarVolumeMounts.begin(), sidecarVolumeMounts.end(), [] (const auto& lhs, const auto& rhs) {
            return lhs->MountPath < rhs->MountPath;
        });
    }

    auto getLayersFromVolume = [] (const TProtoVolume& protoVolume) {
        std::vector<TArtifactKey> layerArtifactKeys;
        layerArtifactKeys.reserve(protoVolume.layers().size());
        for (const auto& layerKey : protoVolume.layers()) {
            layerArtifactKeys.emplace_back(layerKey);
        }
        return layerArtifactKeys;
    };

    auto addRootVolume = [&] (TBaseVolumeParamsPtr params) {
        if (params->VolumeId == jobRootVolumeId) {
            description->JobRootVolumeParams = params;
        }
        description->AllRootVolumeParams.push_back(std::move(params));
    };

    for (const auto& [volumeId, protoVolume] : userJobSpec->volumes()) {
        switch (protoVolume.disk_request_case()) {
            case TProtoVolume::DISK_REQUEST_NOT_SET: {
                YT_VERIFY(volumeId == jobRootVolumeId || sidecarRootVolumeIds.contains(volumeId));
                auto localVolumeParams = New<TLocalDiskVolumeParams>(volumeId, userId);
                localVolumeParams->EnableNodeLayers = protoVolume.enable_node_layers();
                localVolumeParams->LayerArtifactKeys.AddRegularArtifactKeys(getLayersFromVolume(protoVolume));

                // Without layers there is no root volume to create.
                if (localVolumeParams->LayerArtifactKeys.GetAll().empty()) {
                    continue;
                }
                localVolumeParams->AllowReusing = protoVolume.allow_reusing() &&
                    environmentCapabilities.SupportsVolumeReuse;

                addRootVolume(std::move(localVolumeParams));
                break;
            }
            case TProtoVolume::kLocalDiskRequest: {
                const auto& localDiskRequest = protoVolume.local_disk_request();
                auto localVolumeParams = New<TLocalDiskVolumeParams>(volumeId, userId);
                localVolumeParams->EnableNodeLayers = protoVolume.enable_node_layers();

                localVolumeParams->Size = localDiskRequest.disk_request().storage_request_common_parameters().disk_space();
                if (localDiskRequest.disk_request().has_inode_count()) {
                    localVolumeParams->InodeLimit = localDiskRequest.disk_request().inode_count();
                }

                localVolumeParams->AllowReusing = protoVolume.allow_reusing() &&
                    environmentCapabilities.SupportsVolumeReuse;

                localVolumeParams->LayerArtifactKeys.AddRegularArtifactKeys(getLayersFromVolume(protoVolume));

                // Without layers there is no root volume to create, use the disk request for the sandbox instead.
                if (volumeId == jobRootVolumeId && localVolumeParams->LayerArtifactKeys.GetAll().empty()) {
                    if (localDiskRequest.disk_request().storage_request_common_parameters().disk_space()) {
                        description->SandboxDiskSpace = localDiskRequest.disk_request().storage_request_common_parameters().disk_space();
                    }

                    if (localDiskRequest.disk_request().has_inode_count()) {
                        description->SandboxInodeLimit = localDiskRequest.disk_request().inode_count();
                    }
                    continue;
                }

                if (volumeId == jobRootVolumeId || sidecarRootVolumeIds.contains(volumeId)) {
                    addRootVolume(std::move(localVolumeParams));
                } else {
                    description->NonRootVolumeParams.push_back(std::move(localVolumeParams));
                }
                break;
            }
            case TProtoVolume::kNbdDiskRequest: {
                if (volumeId != jobRootVolumeId && !sidecarRootVolumeIds.contains(volumeId)) {
                    THROW_ERROR_EXCEPTION(
                        NExecNode::EErrorCode::LayerUnpackingFailed,
                        "NBD volume %Qv is only supported as a job or sidecar root volume",
                        volumeId);
                }

                const auto& nbdDiskRequest = protoVolume.nbd_disk_request();

                TSandboxNbdRootVolumeSpec sandboxNbdSpec;
                NExecNode::FromProto(&sandboxNbdSpec, nbdDiskRequest);
                auto nbdVolumeParams = New<TNbdDiskVolumeParams>(volumeId, userId, std::move(sandboxNbdSpec));
                nbdVolumeParams->EnableNodeLayers = protoVolume.enable_node_layers();

                nbdVolumeParams->LayerArtifactKeys.AddRegularArtifactKeys(getLayersFromVolume(protoVolume));

                // Without layers, the root volume cannot be created.
                if (nbdVolumeParams->LayerArtifactKeys.GetAll().empty()) {
                    continue;
                }

                addRootVolume(std::move(nbdVolumeParams));
                break;
            }
            case TProtoVolume::kTmpfsStorageRequest: {
                auto tmpfsVolumeParams = New<TTmpfsVolumeParams>(volumeId, userId);
                NExecNode::FromProto(tmpfsVolumeParams.Get(), protoVolume.tmpfs_storage_request());

                tmpfsVolumeParams->AllowReusing = protoVolume.allow_reusing() &&
                    environmentCapabilities.SupportsVolumeReuse;
                tmpfsVolumeParams->EnableNodeLayers = protoVolume.enable_node_layers();

                tmpfsVolumeParams->LayerArtifactKeys.AddRegularArtifactKeys(getLayersFromVolume(protoVolume));

                description->NonRootVolumeParams.push_back(std::move(tmpfsVolumeParams));
                break;
            }
        }
    }

    for (const auto& rootVolumeParams : description->AllRootVolumeParams) {
        rootVolumeParams->EnableNodeLayers = true;
    }
}

const std::vector<TArtifactDescription>& TJobFSSecretary::GetArtifactDescriptors() const
{
    return Description_->Artifacts;
}

void TJobFSSecretary::MarkArtifactsAccessedViaVirtualSandbox(TNonNullPtr<TJobFSDescription> description, const NControllerAgent::NProto::TUserJobSpec* userJobSpec)
{
    if (description->JobRootVolumeParams && !description->JobRootVolumeParams->LayerArtifactKeys.GetAll().empty() && RbindRootVolumeDisabled_) {
        for (auto& artifact : description->Artifacts) {
            if (CanBeAccessedViaVirtualSandbox(artifact, userJobSpec)) {
                artifact.AccessedViaVirtualSandbox = true;
                HasVirtualSandboxArtifacts_ = true;
            }
        }
    }
}

void TJobFSSecretary::MarkArtifactsAccessedViaBind(TNonNullPtr<TJobFSDescription> description)
{
    for (auto& artifact : description->Artifacts) {
        artifact.AccessedViaBind = CanBeAccessedViaBind(artifact);
    }
}

bool TJobFSSecretary::CanBeAccessedViaVirtualSandbox(
    const TArtifactDescription& artifact,
    const NControllerAgent::NProto::TUserJobSpec* userJobSpec) const
{
    if (artifact.BypassArtifactCache ||
        artifact.CopyFile ||
        artifact.Key.data_source().type() != ToProto(EDataSourceType::File))
    {
        return false;
    }

    for (const auto& tmpfsVolume : userJobSpec->tmpfs_volumes()) {
        if (tmpfsVolume.path() == "." || artifact.Name.starts_with(tmpfsVolume.path())) {
            return false;
        }
    }

    return true;
}

bool TJobFSSecretary::CanBeAccessedViaBind(const TArtifactDescription& artifact) const
{
    return !artifact.AccessedViaVirtualSandbox &&
        !artifact.BypassArtifactCache &&
        !artifact.CopyFile;
}

const std::optional<std::string>& TJobFSSecretary::GetDockerImage() const
{
    return ActualDockerImage_;
}

// Note that ActualDockerImage_ can be set multiple times during job preparation.
void TJobFSSecretary::SetDockerImage(std::optional<std::string> image)
{
    ActualDockerImage_ = std::move(image);
}

const std::optional<std::string>& TJobFSSecretary::GetDockerImageId() const
{
    return DockerImageId_;
}

void TJobFSSecretary::SetDockerImageId(std::optional<std::string> imageId)
{
    YT_VERIFY(!std::exchange(DockerImageId_, std::move(imageId)));
}

IVolumePtr TJobFSSecretary::GetJobRootVolume() const
{
    if (!Description_->JobRootVolumeParams) {
        return nullptr;
    }
    auto it = RootVolumes_.find(Description_->JobRootVolumeParams->VolumeId);
    return it != RootVolumes_.end() ? it->second->Volume : nullptr;
}

const IVolumePtr& TJobFSSecretary::GetRootVolume(const std::string& volumeId) const
{
    return GetOrCrash(RootVolumes_, volumeId)->Volume;
}

const THashMap<std::string, TVolumeResultPtr>& TJobFSSecretary::GetRootVolumes() const
{
    return RootVolumes_;
}

void TJobFSSecretary::SetRootVolume(TVolumeResultPtr volume)
{
    EmplaceOrCrash(RootVolumes_, volume->VolumeId, std::move(volume));
}

THashMap<std::string, TVolumeResultPtr> TJobFSSecretary::ReleaseNonReusableRootVolumes()
{
    return ExtractNonReusableVolumes(&RootVolumes_, Description_->AllRootVolumeParams, ReleaseUnfinishedRootVolumes());
}

const IVolumePtr& TJobFSSecretary::GetGpuCheckVolume() const
{
    return GpuCheckVolume_;
}

void TJobFSSecretary::SetGpuCheckVolume(IVolumePtr volume)
{
    YT_VERIFY(!std::exchange(GpuCheckVolume_, std::move(volume)));
}

IVolumePtr TJobFSSecretary::ReleaseGpuCheckVolume()
{
    YT_TLOG_DEBUG("Releasing GPU check volume");
    return std::move(GpuCheckVolume_);
}

bool TJobFSSecretary::IsRbindRootVolumeDisabled() const
{
    return RbindRootVolumeDisabled_;
}

const THashSet<std::string>& TJobFSSecretary::GetNbdDeviceIds() const
{
    return NbdDeviceIds_;
}

THashSet<std::string> TJobFSSecretary::ReleaseNbdDeviceIds()
{
    YT_TLOG_DEBUG("Releasing NBD device ids");
    return std::move(NbdDeviceIds_);
}

TBaseVolumeParamsPtr TJobFSSecretary::GetJobRootVolumeParams() const
{
    return Description_->JobRootVolumeParams;
}

const std::vector<TBaseVolumeParamsPtr>& TJobFSSecretary::GetAllRootVolumeParams() const
{
    return Description_->AllRootVolumeParams;
}

std::vector<TBaseVolumeParamsPtr> TJobFSSecretary::GetRootVolumesToPrepare() const
{
    return Description_->AllRootVolumeParams
        | std::views::filter([this] (const auto& volumeParams) {
            return !RootVolumes_.contains(volumeParams->VolumeId);
        })
        | RangeTo<std::vector<TBaseVolumeParamsPtr>>();
}

TBaseVolumeParamsPtr TJobFSSecretary::GetGpuCheckVolumeParams() const
{
    return Description_->GpuCheckVolumeParams;
}

const THashMap<std::string, TVolumeResultPtr>& TJobFSSecretary::GetNonRootVolumes() const
{
    return NonRootVolumes_;
}

THashMap<std::string, TVolumeResultPtr> TJobFSSecretary::ReleaseNonReusableNonRootVolumes()
{
    return ExtractNonReusableVolumes(&NonRootVolumes_, Description_->NonRootVolumeParams, ReleaseUnfinishedNonRootVolumes());
}

void TJobFSSecretary::SetNonRootVolume(TVolumeResultPtr volume)
{
    EmplaceOrCrash(NonRootVolumes_, volume->VolumeId, std::move(volume));
}

std::vector<TBaseVolumeParamsPtr> TJobFSSecretary::GetNonRootVolumesToPrepare() const
{
    return Description_->NonRootVolumeParams
        | std::views::filter([this] (const auto& volumeParams) {
            return !NonRootVolumes_.contains(volumeParams->VolumeId);
        })
        | RangeTo<std::vector<TBaseVolumeParamsPtr>>();
}

size_t TJobFSSecretary::GetTmpfsVolumeCount() const
{
    i64 tmpfsVolumeCount = 0;
    for (const auto& [volumeId, volume] : NonRootVolumes_) {
        if (volume->VolumeType == EVolumeType::Tmpfs) {
            ++tmpfsVolumeCount;
        }
    }
    return tmpfsVolumeCount;
}

const std::optional<TVirtualSandboxOptions>& TJobFSSecretary::GetVirtualSandboxOptions() const
{
    return VirtualSandboxOptions_;
}

void TJobFSSecretary::SetVirtualSandboxReader(NNbd::NImage::IImageReaderPtr reader)
{
    YT_VERIFY(VirtualSandboxOptions_);
    VirtualSandboxOptions_->Reader = std::move(reader);
}

const std::optional<i64>& TJobFSSecretary::GetSandboxDiskSpace() const
{
    return Description_->SandboxDiskSpace;
}

const std::optional<i64>& TJobFSSecretary::GetSandboxInodeLimit() const
{
    return Description_->SandboxInodeLimit;
}

std::vector<IVolumePtr> TJobFSSecretary::ReleaseVolumes()
{
    YT_TLOG_DEBUG("Releasing volumes");

    std::vector<IVolumePtr> volumes;
    volumes.reserve(1 + RootVolumes_.size() + NonRootVolumes_.size());
    auto append = [&] (TVolumeMap collection) {
        for (auto& [_, result] : collection) {
            volumes.push_back(std::move(result->Volume));
        }
    };
    volumes.push_back(std::move(GpuCheckVolume_));
    append(ReleaseUnfinishedRootVolumes());
    append(std::exchange(RootVolumes_, {}));
    append(ReleaseUnfinishedNonRootVolumes());
    append(std::exchange(NonRootVolumes_, {}));

    return volumes;
}

THashMap<std::string, TVolumeResultPtr> TJobFSSecretary::ReleaseUnfinishedRootVolumes()
{
    return {};
}

THashMap<std::string, TVolumeResultPtr> TJobFSSecretary::ReleaseUnfinishedNonRootVolumes()
{
    return {};
}

const std::vector<TBaseVolumeParamsPtr>& TJobFSSecretary::GetNonRootVolumeParams() const
{
    return Description_->NonRootVolumeParams;
}

const std::vector<TVolumeMountPtr>& TJobFSSecretary::GetJobVolumeMounts() const
{
    return Description_->JobVolumeMounts;
}

bool TJobFSSecretary::HasJobVolumeRequests() const
{
    return Description_->HasJobVolumeRequests;
}

const THashMap<std::string, std::vector<TVolumeMountPtr>>& TJobFSSecretary::GetSidecarsVolumeMounts() const
{
    return Description_->SidecarsVolumeMounts;
}

THashMap<std::string, std::string> TJobFSSecretary::GetSidecarRootPaths() const
{
    return {};
}

const TArtifactPtr& TJobFSSecretary::GetArtifactByName(const std::string& name) const
{
    return GetOrCrash(NameToPreparedArtifacts_, name);
}

const TArtifactDescription& TJobFSSecretary::GetUserArtifactDescriptor(const std::string& name) const
{
    int index = GetOrCrash(Description_->UserArtifactNameToIndex, name);
    return Description_->Artifacts[index];
}

std::vector<TArtifactDescription> TJobFSSecretary::GetArtifactsToCache() const
{
    if (ArtifactsCached_) {
        return {};
    }

    std::vector<TArtifactDescription> result;
    result.reserve(size(Description_->Artifacts));
    for (const auto& artifact : Description_->Artifacts) {
        if (!artifact.BypassArtifactCache && !artifact.AccessedViaVirtualSandbox) {
            result.push_back(artifact);
        }
    }
    return result;
}

void TJobFSSecretary::SetCachedArtifacts(std::vector<TArtifactPtr> artifacts)
{
    if (empty(artifacts)) {
        return;
    }

    int cacheIndex = 0;
    for (auto& artifact : Description_->Artifacts) {
        if (!artifact.BypassArtifactCache && !artifact.AccessedViaVirtualSandbox) {
            YT_VERIFY(cacheIndex < ssize(artifacts));
            NameToPreparedArtifacts_[artifact.Name] = std::move(artifacts[cacheIndex++]);
        }
    }
    YT_VERIFY(cacheIndex == ssize(artifacts));
    ArtifactsCached_ = true;
}

const NLogging::TLogger& TJobFSSecretary::GetLogger() const
{
    return Logger;
}

void TJobFSSecretary::ReleaseWorkspaceResources()
{ }

void TJobFSSecretary::ReleaseArtifacts()
{
    YT_TLOG_DEBUG("Releasing artifacts");

    NameToPreparedArtifacts_.clear();
}

void TJobFSSecretary::OnNewJobStarted(TJobId jobId)
{
    JobId_ = jobId;
    Logger = BaseLogger_.WithTag("JobId", jobId);

    RbindRootVolumeDisabled_ = false;
    DockerImageId_.reset();
    GpuCheckVolume_.Reset();
    NbdDeviceIds_.clear();

    // Cleanup must leave only reusable volumes in both collections.
    VerifyReusableVolumes(Description_->AllRootVolumeParams, RootVolumes_);
    VerifyReusableVolumes(Description_->NonRootVolumeParams, NonRootVolumes_);

    VirtualSandboxOptions_.reset();
    HasVirtualSandboxArtifacts_ = false;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NExecNode
