#pragma once

#include "artifact_description.h"
#include "helpers.h"
#include "preparation_options.h"
#include "private.h"
#include "public.h"
#include "volume.h"

#include <yt/yt/ytlib/controller_agent/proto/job.pb.h>

#include <yt/yt/core/logging/log.h>

#include <library/cpp/yt/memory/non_null_ptr.h>

#include <optional>

namespace NYT::NExecNode {

////////////////////////////////////////////////////////////////////////////////

struct TJobFSDescription
    : public TRefCounted
{
    std::vector<TArtifactDescription> Artifacts;
    THashMap<std::string, int> UserArtifactNameToIndex;
    std::optional<std::string> DockerImage;
    //! Alias of the main job's entry in AllRootVolumeParams; absent for jobs without a root volume.
    TBaseVolumeParamsPtr JobRootVolumeParams;
    std::vector<TBaseVolumeParamsPtr> AllRootVolumeParams;
    TBaseVolumeParamsPtr GpuCheckVolumeParams;
    std::vector<TBaseVolumeParamsPtr> NonRootVolumeParams;
    std::vector<TVolumeMountPtr> JobVolumeMounts;
    bool HasJobVolumeRequests = false;
    THashMap<std::string, std::vector<TVolumeMountPtr>> SidecarsVolumeMounts;
    std::optional<i64> SandboxDiskSpace;
    std::optional<i64> SandboxInodeLimit;
};
DEFINE_REFCOUNTED_TYPE(TJobFSDescription)

////////////////////////////////////////////////////////////////////////////////

//! Stores job artifacts and layer keys (does not prepare or download them).
class TJobFSSecretary
    : public TRefCounted
{
public:
    TJobFSSecretary(
        IBootstrap* bootstrap,
        NLogging::TLogger logger);

    //! Must be called before any other methods during job preparation.
    void ConfigureFromSpec(
        TJobId jobId,
        const NControllerAgent::NProto::TJobSpecExt& jobSpecExt,
        const NControllerAgent::NProto::TUserJobSpec* userJobSpec,
        int userId,
        bool hasNbdServer,
        bool enableVirtualSandbox,
        bool enableRootVolumeDiskQuota,
        bool needGpuLayers);

    const std::vector<TArtifactDescription>& GetArtifactDescriptors() const;

    const std::optional<std::string>& GetDockerImage() const;
    void SetDockerImage(std::optional<std::string> image);

    const std::optional<std::string>& GetDockerImageId() const;
    void SetDockerImageId(std::optional<std::string> imageId);

    //! Returns the main job's root volume, if prepared.
    IVolumePtr GetJobRootVolume() const;
    const IVolumePtr& GetRootVolume(const std::string& volumeId) const;
    const THashMap<std::string, TVolumeResultPtr>& GetRootVolumes() const;
    void SetRootVolume(TVolumeResultPtr volume);
    THashMap<std::string, TVolumeResultPtr> ReleaseNonReusableRootVolumes();

    const IVolumePtr& GetGpuCheckVolume() const;
    void SetGpuCheckVolume(IVolumePtr volume);
    IVolumePtr ReleaseGpuCheckVolume();

    bool IsRbindRootVolumeDisabled() const;

    const THashSet<std::string>& GetNbdDeviceIds() const;
    THashSet<std::string> ReleaseNbdDeviceIds();

    TBaseVolumeParamsPtr GetJobRootVolumeParams() const;
    const std::vector<TBaseVolumeParamsPtr>& GetAllRootVolumeParams() const;

    //! Returns job and sidecar root volume params that need preparation,
    //! excluding already prepared reusable volumes. Shared roots are returned only once.
    std::vector<TBaseVolumeParamsPtr> GetRootVolumesToPrepare() const;

    TBaseVolumeParamsPtr GetGpuCheckVolumeParams() const;

    const THashMap<std::string, TVolumeResultPtr>& GetNonRootVolumes() const;
    THashMap<std::string, TVolumeResultPtr> ReleaseNonReusableNonRootVolumes();
    void SetNonRootVolume(TVolumeResultPtr volume);

    //! Returns volume params that need preparation (excludes already prepared reusable volumes).
    std::vector<TBaseVolumeParamsPtr> GetNonRootVolumesToPrepare() const;

    size_t GetTmpfsVolumeCount() const;

    const std::optional<TVirtualSandboxOptions>& GetVirtualSandboxOptions() const;
    void SetVirtualSandboxReader(NNbd::NImage::IImageReaderPtr reader);

    const std::optional<i64>& GetSandboxDiskSpace() const;
    const std::optional<i64>& GetSandboxInodeLimit() const;
    std::vector<IVolumePtr> ReleaseVolumes();

    const std::vector<TBaseVolumeParamsPtr>& GetNonRootVolumeParams() const;

    const std::vector<TVolumeMountPtr>& GetJobVolumeMounts() const;
    bool HasJobVolumeRequests() const;

    const THashMap<std::string, std::vector<TVolumeMountPtr>>& GetSidecarsVolumeMounts() const;

    virtual THashMap<std::string, std::string> GetSidecarRootPaths() const;

    const TArtifactPtr& GetArtifactByName(const std::string& name) const;

    const TArtifactDescription& GetUserArtifactDescriptor(const std::string& name) const;

    virtual void ReleaseWorkspaceResources();

    //! Returns artifact descriptions that need to be cached
    //! (excludes artifacts that bypass cache or are accessed via virtual sandbox).
    std::vector<TArtifactDescription> GetArtifactsToCache() const;

    //! Sets cached artifact pointers. The size must match GetArtifactsToCache().
    //! Uses the same filtering logic to find the right slots in Artifacts.
    void SetCachedArtifacts(std::vector<TArtifactPtr> artifacts);

    void ReleaseArtifacts();

protected:
    const NLogging::TLogger& GetLogger() const;

    virtual THashMap<std::string, TVolumeResultPtr> ReleaseUnfinishedRootVolumes();
    virtual THashMap<std::string, TVolumeResultPtr> ReleaseUnfinishedNonRootVolumes();

    virtual void ConfigureVolumes(
        TNonNullPtr<TJobFSDescription> description,
        const NControllerAgent::NProto::TUserJobSpec* userJobSpec,
        int userId);

    virtual void OnNewJobStarted(TJobId jobId);

private:
    friend class TJobFSSecretaryTestPeer;

    TJobId JobId_;
    IBootstrap* const Bootstrap_;
    const NLogging::TLogger BaseLogger_;
    NLogging::TLogger Logger;
    bool RbindRootVolumeDisabled_ = false;

    std::optional<std::string> ActualDockerImage_;
    std::optional<std::string> DockerImageId_;
    IVolumePtr GpuCheckVolume_;
    THashSet<std::string> NbdDeviceIds_;
    THashMap<std::string, TVolumeResultPtr> RootVolumes_;
    THashMap<std::string, TVolumeResultPtr> NonRootVolumes_;
    std::optional<TVirtualSandboxOptions> VirtualSandboxOptions_;
    THashMap<std::string, TArtifactPtr> NameToPreparedArtifacts_;
    bool HasVirtualSandboxArtifacts_ = false;
    bool ArtifactsCached_ = false;

    TIntrusivePtr<const TJobFSDescription> Description_ = New<const TJobFSDescription>();

    void ConfigureUserArtifacts(TNonNullPtr<TJobFSDescription> description, const NControllerAgent::NProto::TUserJobSpec* userJobSpec);
    void ConfigureGpuCheckVolume(TNonNullPtr<TJobFSDescription> description, const NControllerAgent::NProto::TUserJobSpec* userJobSpec, int userId);
    void ConfigureDockerImage(TNonNullPtr<TJobFSDescription> description, const NControllerAgent::NProto::TUserJobSpec* userJobSpec);
    void ConfigureUdfArtifacts(TNonNullPtr<TJobFSDescription> description, const NControllerAgent::NProto::TJobSpecExt& jobSpecExt);
    void ConfigureNbdDeviceIds(TNonNullPtr<TJobFSDescription> description);
    void AddGpuToppingLayersIfNeeded(const NControllerAgent::NProto::TUserJobSpec* userJobSpec);
    void VerifyDescriptionMatchesApplied(const TJobFSDescriptionPtr& current) const;
    void ApplyDescription(TJobFSDescriptionPtr&& description);
    void CheckConfiguration(bool hasNbdServer) const;

    void MarkArtifactsAccessedViaVirtualSandbox(TNonNullPtr<TJobFSDescription> description, const NControllerAgent::NProto::TUserJobSpec* userJobSpec);
    void MarkArtifactsAccessedViaBind(TNonNullPtr<TJobFSDescription> description);
    bool CanBeAccessedViaVirtualSandbox(const TArtifactDescription& artifact, const NControllerAgent::NProto::TUserJobSpec* userJobSpec) const;
    bool CanBeAccessedViaBind(const TArtifactDescription& artifact) const;
};

DEFINE_REFCOUNTED_TYPE(TJobFSSecretary)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NExecNode
