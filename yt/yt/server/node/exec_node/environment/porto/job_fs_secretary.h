#pragma once

#include "overlay_data.h"
#include "public.h"

#include <yt/yt/server/node/exec_node/artifact.h>
#include <yt/yt/server/node/exec_node/job_fs_secretary.h>
#include <yt/yt/server/node/exec_node/volume_artifact.h>

namespace NYT::NExecNode {

////////////////////////////////////////////////////////////////////////////////

//! Prepared overlay layer data, indexed by artifact key.
struct TPreparedLayers
{
    THashMap<TArtifactKey, TOverlayData> ArtifactKeyToOverlayData;
};

class TPortoJobFSSecretary
    : public TJobFSSecretary
{
public:
    using TJobFSSecretary::TJobFSSecretary;

    void AddPreparedLayers(TPreparedLayers layers);
    bool HasPreparedLayer(const TArtifactKey& key) const;

    //! Includes the virtual sandbox layer for the configured main job root.
    std::vector<TOverlayData> GetPreparedOverlayData(const TBaseVolumeParams& params) const;

    //! Register the first physical volume on the job invoker so cleanup can release it if preparation fails.
    void RegisterUnfinishedRootVolume(const TVolumeResultPtr& volume);
    void RegisterUnfinishedNonRootVolume(const TVolumeResultPtr& volume);
    void MarkRootVolumeReady(const std::string& volumeId);
    void MarkNonRootVolumeReady(const std::string& volumeId);

    THashSet<std::string> GetOwnedVolumePaths() const;
    THashMap<std::string, std::string> GetSidecarRootPaths() const override;

    void ReleaseWorkspaceResources() override;

private:
    void OnNewJobStarted(TJobId jobId) override;
    THashMap<std::string, TVolumeResultPtr> ReleaseUnfinishedRootVolumes() override;
    THashMap<std::string, TVolumeResultPtr> ReleaseUnfinishedNonRootVolumes() override;

    void ConfigureVolumes(
        TNonNullPtr<TJobFSDescription> description,
        const NControllerAgent::NProto::TUserJobSpec* userJobSpec,
        int userId) override;

    TPreparedLayers PreparedLayers_;
    THashMap<std::string, TVolumeResultPtr> UnfinishedRootVolumes_;
    THashMap<std::string, TVolumeResultPtr> UnfinishedNonRootVolumes_;
};

DEFINE_REFCOUNTED_TYPE(TPortoJobFSSecretary)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NExecNode
