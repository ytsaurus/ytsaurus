#include "job_workspace_builder.h"

#include "job_fs_secretary.h"
#include "slot.h"
#include "slot_location.h"

#include <yt/yt/server/node/exec_node/allocation.h>
#include <yt/yt/server/node/exec_node/job_fs_secretary.h>
#include <yt/yt/server/node/exec_node/job_gpu_checker.h>
#include <yt/yt/server/node/exec_node/slot.h>
#include <yt/yt/server/node/exec_node/volume.h>

#include <yt/yt/server/lib/exec_node/helpers.h>

#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/actions/cancelable_context.h>

#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/thread_affinity.h>

#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/fs.h>

#include <library/cpp/yt/memory/non_null_ptr.h>

namespace NYT::NExecNode {

using namespace NConcurrency;
using namespace NContainers;
using namespace NJobAgent;
using namespace NFS;

////////////////////////////////////////////////////////////////////////////////

#ifdef _linux_

static const std::string SetupCommandsTag = "setup";

////////////////////////////////////////////////////////////////////////////////

class TPortoJobWorkspaceBuilder
    : public TJobWorkspaceBuilder
{
public:
    TPortoJobWorkspaceBuilder(
        IInvokerPtr invoker,
        TJobWorkspaceBuildingContext context,
        IJobDirectoryManagerPtr directoryManager,
        TGpuManagerPtr gpuManager)
        : TJobWorkspaceBuilder(
            std::move(invoker),
            std::move(context),
            std::move(directoryManager))
        , GpuManager_(std::move(gpuManager))
    { }

private:
    const TGpuManagerPtr GpuManager_;

    TPortoJobFSSecretaryPtr GetFSSecretary() const
    {
        return StaticPointerCast<TPortoJobFSSecretary>(Context_.FSSecretary);
    }

    TPortoUserSlotPtr GetSlot() const
    {
        return StaticPointerCast<TPortoUserSlot>(Context_.Slot);
    }

    TFuture<void> DoPrepareLayers() override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        ValidateJobPhase(EJobPhase::CachingArtifacts);
        SetJobPhase(EJobPhase::PreparingLayers);

        auto slot = GetSlot();
        auto fsSecretary = GetFSSecretary();
        auto rootVolumeParams = fsSecretary->GetJobRootVolumeParams();

        if (fsSecretary->GetDockerImage() && !rootVolumeParams) {
            return MakeFuture(TError(
                NExecNode::EErrorCode::DockerImagePullingFailed,
                "External docker image is not supported in Porto job environment"));
        }

        if (!rootVolumeParams && fsSecretary->HasJobVolumeRequests()) {
            return MakeFuture(TError(
                NExecNode::EErrorCode::UserJobWithoutLayers,
                "User job in Porto environment requires at least one root filesystem layer "
                "when job volumes or a sandbox disk quota are requested"));
        }

        THashSet<TArtifactKey> uniqueLayers;
        auto tryInsertLayerKey = [&] (const TArtifactKey& key) {
            if (!fsSecretary->HasPreparedLayer(key)) {
                uniqueLayers.insert(key);
            }
        };

        for (const auto& params : fsSecretary->GetRootVolumesToPrepare()) {
            for (const auto& key : params->LayerArtifactKeys.GetAll()) {
                tryInsertLayerKey(key);
            }
        }

        if (auto gpuVolumeParams = fsSecretary->GetGpuCheckVolumeParams(); gpuVolumeParams) {
            for (const auto& key : gpuVolumeParams->LayerArtifactKeys.GetAll()) {
                tryInsertLayerKey(key);
            }
        }

        for (const auto& params : fsSecretary->GetNonRootVolumesToPrepare()) {
            for (const auto& key : params->LayerArtifactKeys.GetAll()) {
                tryInsertLayerKey(key);
            }
        }

        const TVirtualSandboxOptions* virtualSandboxOptions = nullptr;
        if (!fsSecretary->GetJobRootVolume()) {
            if (const auto& data = fsSecretary->GetVirtualSandboxOptions();
                data && !fsSecretary->HasPreparedLayer(data->ArtifactKey))
            {
                virtualSandboxOptions = &*data;
            }
        }

        if (uniqueLayers.empty() && !virtualSandboxOptions) {
            YT_TLOG_DEBUG("Layer preparation is not needed");
            return OKFuture;
        }

        SetNowTime(TimePoints_.PrepareLayersStartTime);

        auto totalLayerCount = uniqueLayers.size() + (virtualSandboxOptions ? 1 : 0);
        YT_TLOG_INFO("Preparing layers")
            .With("LayerCount", totalLayerCount);

        std::vector<TOverlayLayerPreparationOptions> layerOptions;
        layerOptions.reserve(totalLayerCount);
        for (const auto& key : uniqueLayers) {
            layerOptions.push_back(TOverlayLayerPreparationOptions{
                .ArtifactKey = key,
            });
        }
        if (virtualSandboxOptions) {
            layerOptions.push_back(TOverlayLayerPreparationOptions{
                .ArtifactKey = virtualSandboxOptions->ArtifactKey,
                .ImageReader = virtualSandboxOptions->Reader,
            });
        }

        auto layerFutures = slot->PrepareLayers(
            Context_.Job->GetId(),
            layerOptions,
            Context_.ArtifactDownloadContext);
        YT_VERIFY(layerFutures.size() == layerOptions.size());

        return AllSucceeded(std::move(layerFutures))
            .ToImmediatelyCancelable()
            .AsUnique()
            .Apply(BIND([
                this,
                this_ = MakeStrong(this),
                layerOptions = std::move(layerOptions)
            ] (TErrorOr<std::vector<TOverlayData>>&& overlayDataArrayOrError) mutable {
                if (!overlayDataArrayOrError.IsOK()) {
                    YT_TLOG_WARNING("Failed to prepare overlay layers")
                        .With(overlayDataArrayOrError);

                    THROW_ERROR_EXCEPTION(NExecNode::EErrorCode::OverlayLayerPreparationFailed, "Failed to prepare overlay layers")
                        .With(overlayDataArrayOrError);
                }

                auto& overlayDataArray = overlayDataArrayOrError.Value();
                YT_VERIFY(overlayDataArray.size() == layerOptions.size());
                TPreparedLayers preparedLayers;
                for (int i = 0; i < std::ssize(layerOptions); ++i) {
                    EmplaceOrCrash(
                        preparedLayers.ArtifactKeyToOverlayData,
                        std::move(layerOptions[i].ArtifactKey),
                        std::move(overlayDataArray[i]));
                }
                GetFSSecretary()->AddPreparedLayers(std::move(preparedLayers));

                YT_TLOG_INFO("All layers prepared");
                SetNowTime(TimePoints_.PrepareLayersFinishTime);
            }).AsyncVia(Invoker_));
    }

    TFuture<void> DoPrepareRootVolumes() override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        ValidateJobPhase(EJobPhase::PreparingSlotDirectories);
        SetJobPhase(EJobPhase::PreparingVolumes);

        auto slot = GetSlot();

        SetNowTime(TimePoints_.PrepareRootVolumeStartTime);

        auto fsSecretary = GetFSSecretary();
        auto volumes = fsSecretary->GetRootVolumesToPrepare();
        std::vector<std::vector<TOverlayData>> perVolumeOverlayData;
        perVolumeOverlayData.reserve(volumes.size());
        for (const auto& params : volumes) {
            perVolumeOverlayData.push_back(fsSecretary->GetPreparedOverlayData(*params));
        }

        TVolumePreparationOptions options;
        options.JobId = Context_.Job->GetId();
        options.ArtifactDownloadContext = Context_.ArtifactDownloadContext;
        options.UserSandboxOptions = Context_.UserSandboxOptions;

        for (const auto& [volumeId, volume] : fsSecretary->GetRootVolumes()) {
            YT_TLOG_INFO("Reusing root volume")
                .With("VolumeId", volumeId)
                .With("VolumePath", volume->Volume->GetPath());
        }

        return slot->PrepareRootVolumes(volumes, std::move(perVolumeOverlayData), fsSecretary, options)
            .AsUnique()
            .Apply(BIND([slot, fsSecretary, this, this_ = MakeStrong(this)] (TErrorOr<TVolumesPreparationResult>&& resultOrError) {
                auto& result = resultOrError.ValueOrThrow(
                    NExecNode::EErrorCode::RootVolumePreparationFailed,
                    "Failed to prepare root volumes");
                return PreparePortoRootVolumeDirectories(
                    result,
                    fsSecretary,
                    Invoker_,
                    BIND([slot, userId = Context_.UserSandboxOptions.UserId] (const IVolumePtr& rootVolume) {
                        return slot->CreateRootVolumeDirectories(rootVolume, userId);
                    }));
            }).AsyncVia(Invoker_))
            .Apply(BIND([this, this_ = MakeStrong(this)] {
                YT_ASSERT_THREAD_AFFINITY(JobThread);
                SetNowTime(TimePoints_.PrepareRootVolumeFinishTime);
            }).AsyncVia(Invoker_));
    }

    TFuture<void> DoPrepareNonRootVolumes() override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        SetNowTime(TimePoints_.PrepareNonRootVolumesStartTime);

        auto fsSecretary = GetFSSecretary();
        if (fsSecretary->GetNonRootVolumeParams().empty()) {
            SetNowTime(TimePoints_.PrepareNonRootVolumesFinishTime);
            return OKFuture;
        }

        auto volumes = fsSecretary->GetNonRootVolumesToPrepare();
        std::vector<std::vector<TOverlayData>> perVolumeOverlayData;
        perVolumeOverlayData.reserve(volumes.size());
        for (const auto& volume : volumes) {
            perVolumeOverlayData.push_back(fsSecretary->GetPreparedOverlayData(*volume));
        }

        return GetSlot()->PrepareNonRootVolumes(
            Context_.Job->GetId(),
            GetJobRootVolume(),
            volumes,
            std::move(perVolumeOverlayData),
            Context_.UserSandboxOptions.JobVolumeMounts,
            fsSecretary)
            .AsUnique()
            .Apply(BIND([this, this_ = MakeStrong(this)] (TErrorOr<TVolumesPreparationResult>&& resultOrError) {
                if (!resultOrError.IsOK()) {
                    THROW_ERROR_EXCEPTION(NExecNode::EErrorCode::NonRootVolumePreparationFailed, "Failed to prepare non-root volumes")
                        .With(resultOrError);
                }

                auto& result = resultOrError.Value();
                if (!result.Error.IsOK()) {
                    THROW_ERROR_EXCEPTION(NExecNode::EErrorCode::NonRootVolumePreparationFailed, "Failed to prepare non-root volumes")
                        .With(result.Error);
                }
                SetNowTime(TimePoints_.PrepareNonRootVolumesFinishTime);
            }).AsyncVia(Invoker_))
            // TODO(krasovav): Remove it (YT-27698).
            .ToUncancelable();
    }

    TFuture<void> DoPrepareGpuCheckVolume() override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        auto slot = GetSlot();
        auto fsSecretary = GetFSSecretary();
        const auto gpuVolumeParams = fsSecretary->GetGpuCheckVolumeParams();

        if (!gpuVolumeParams) {
            YT_TLOG_DEBUG("GPU check volume preparation is not needed");
            return OKFuture;
        }

        SetNowTime(TimePoints_.PrepareGpuCheckVolumeStartTime);
        YT_TLOG_INFO("Preparing GPU check volume")
            .With("Volume", gpuVolumeParams);

        TVolumePreparationOptions options;
        options.JobId = Context_.Job->GetId();
        options.ArtifactDownloadContext = Context_.ArtifactDownloadContext;

        return slot->PrepareGpuCheckVolume(
            fsSecretary->GetPreparedOverlayData(*gpuVolumeParams),
            gpuVolumeParams,
            fsSecretary,
            options)
            .Apply(BIND([this, this_ = MakeStrong(this)] (const TError& error) {
                error.ThrowOnError(NExecNode::EErrorCode::RootVolumePreparationFailed, "Failed to prepare GPU check volume");
                YT_TLOG_DEBUG("GPU check volume prepared");
                SetNowTime(TimePoints_.PrepareGpuCheckVolumeFinishTime);
            }).AsyncVia(Invoker_));
    }

    TFuture<void> DoBindJobRootVolume() override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        ValidateJobPhase(EJobPhase::PreparingVolumes);
        SetJobPhase(EJobPhase::LinkingVolumes);

        auto slot = GetSlot();
        auto rootVolume = GetJobRootVolume();
        if (rootVolume && !Context_.UserSandboxOptions.DisableRbindRootVolume) {
            return slot->RbindRootVolume(rootVolume)
                .Apply(BIND(
                    [
                        this,
                        this_ = MakeStrong(this)
                    ] (const TErrorOr<IVolumePtr>& volumeOrError) {
                        if (!volumeOrError.IsOK()) {
                            YT_TLOG_WARNING("Failed to prepare root volume")
                                .With(volumeOrError);

                            THROW_ERROR_EXCEPTION(NExecNode::EErrorCode::RootVolumePreparationFailed, "Failed to prepare root volume")
                                .With(volumeOrError);
                        }
                    })
                    .AsyncVia(Invoker_))
                .ToImmediatelyCancelable();
        } else {
            YT_TLOG_DEBUG("Root volume binding is not needed");
        }

        return OKFuture;
    }

    TFuture<void> DoLinkVolumes() override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        ValidateJobPhase(EJobPhase::LinkingVolumes);
        SetNowTime(TimePoints_.LinkVolumesStartTime);

        auto slot = GetSlot();
        auto volumes = GetValues(Context_.FSSecretary->GetNonRootVolumes());

        std::vector<TFuture<void>> linkFutures;
        linkFutures.push_back(slot->LinkVolumes(GetJobRootVolume(), volumes, Context_.UserSandboxOptions.JobVolumeMounts));
        for (const auto& [_, volumeMounts] : Context_.FSSecretary->GetSidecarsVolumeMounts()) {
            if (volumeMounts.size() <= 1) {
                continue;
            }

            auto rootMountIt = std::find_if(volumeMounts.begin(), volumeMounts.end(), [] (const auto& volumeMount) {
                return volumeMount->MountPath == TAbsoluteNormalizedPath("/");
            });
            YT_VERIFY(rootMountIt != volumeMounts.end());

            auto rootVolume = Context_.FSSecretary->GetRootVolume((*rootMountIt)->VolumeId);
            YT_VERIFY(rootVolume);
            linkFutures.push_back(slot->LinkVolumes(rootVolume, volumes, volumeMounts));
        }

        return AllSet(std::move(linkFutures))
            .Apply(BIND([this, this_ = MakeStrong(this)] (const std::vector<TError>& errors) {
                for (const auto& error : errors) {
                    error.ThrowOnError(NExecNode::EErrorCode::NonRootVolumeLinkingFailed, "Failed to link non-root volumes");
                }

                YT_TLOG_DEBUG("Linked non-root volumes")
                    .With("VolumeIds", GetKeys(Context_.FSSecretary->GetNonRootVolumes()));
                SetNowTime(TimePoints_.LinkVolumesFinishTime);
            }).AsyncVia(Invoker_))
            .ToUncancelable();
    }

    TFuture<void> DoPrepareSandboxDirectories() override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        ValidateJobPhase(EJobPhase::ValidatingRootFS);
        SetJobPhase(EJobPhase::PreparingSandboxDirectories);

        YT_TLOG_INFO("Started preparing sandbox directories");

        return Context_.Slot->PrepareSandboxDirectories(Context_.UserSandboxOptions)
            .Apply(BIND([this, this_ = MakeStrong(this)] {
                if (GetJobRootVolume()) {
                    MakeFilesForArtifactBinds();
                } else {
                    MakeArtifactSymlinks();
                }

                YT_TLOG_INFO("Finished preparing sandbox directories");
            }).AsyncVia(Invoker_));
    }

    TRootFS MakeWritableRootFS()
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        auto rootVolume = GetJobRootVolume();
        YT_VERIFY(rootVolume);

        auto binds = Context_.Binds;

        for (const auto& bind : ResultHolder_.RootBinds) {
            binds.push_back(bind);
        }

        return TRootFS{
            .RootPath = rootVolume->GetPath(),
            .IsRootReadOnly = false,
            .Binds = std::move(binds),
        };
    }

    TRootFS MakeWritableGpuCheckRootFS()
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        YT_VERIFY(Context_.FSSecretary->GetGpuCheckVolume());

        std::vector<NContainers::TBind> binds;
        for (const auto& path : GpuManager_->GetRequiredHostPaths()) {
            binds.push_back(NContainers::TBind{
                .SourcePath = path,
                .TargetPath = path,
                .ReadOnly = true,
            });
        }

        return TRootFS{
            .RootPath = Context_.FSSecretary->GetGpuCheckVolume()->GetPath(),
            .IsRootReadOnly = false,
            .Binds = std::move(binds),
        };
    }

    TFuture<void> DoRunSetupCommand() override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        ValidateJobPhase(EJobPhase::PreparingSandboxDirectories);
        SetJobPhase(EJobPhase::RunningSetupCommands);

        const auto& commands = Context_.SetupCommands;
        if (!GetJobRootVolume()) {
            if (Context_.Job->HasUserJobSpec() && !commands.empty()) {
                return MakeFuture(TError(
                    NExecNode::EErrorCode::UserJobWithoutLayers,
                    "Running setup commands for a Porto user job requires a job root volume"));
            }
            return OKFuture;
        }

        auto slot = GetSlot();

        ResultHolder_.SetupCommandCount = commands.size();

        if (commands.empty()) {
            YT_TLOG_DEBUG("No setup command is needed");

            return OKFuture;
        }

        YT_TLOG_INFO("Running setup commands");

        return slot->RunPreparationCommands(
            Context_.Job->GetId(),
            commands,
            MakeWritableRootFS(),
            Context_.CommandUser,
            /*devices*/ std::nullopt,
            /*hostName*/ std::nullopt,
            /*ipAddresses*/ {},
            /*tag*/ SetupCommandsTag,
            /*throwOnFailedCommand*/ true)
            .AsVoid();
    }

    TFuture<void> DoRunCustomPreparations() override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        YT_TLOG_DEBUG("Running custom preparations");

        ValidateJobPhase(EJobPhase::RunningSetupCommands);
        SetJobPhase(EJobPhase::RunningCustomPreparations);

        return OKFuture;
    }

    TFuture<void> DoApplyNetworkPriority() override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        if (!Context_.NeedGpu) {
            return OKFuture;
        }

        auto networkPriority = Context_.Job->GetAllocation()->GetNetworkPriority();

        return BIND([this, this_ = MakeStrong(this), networkPriority] {
            GpuManager_->ApplyNetworkPriority(networkPriority);
        })
            .AsyncVia(Invoker_)
            .Run();
    }

    TFuture<void> DoRunGpuCheckCommand() override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        if (Context_.GpuCheckOptions) {
            // NB: The GPU chain does not drive job phases.
            YT_VERIFY(Context_.FSSecretary->GetGpuCheckVolume());

            auto options = *Context_.GpuCheckOptions;

            auto context = TJobGpuCheckerContext{
                .Slot = Context_.Slot,
                .Job = Context_.Job,
                .RootFS = MakeWritableGpuCheckRootFS(),
                .CommandUser = Context_.CommandUser,
                .Type = EGpuCheckType::Preliminary,
                .Options = options,
                .CurrentStartIndex = 0,
                // It is preliminary (not extra) GPU check.
                .TestExtraGpuCheckCommandFailure = false,
            };

            auto checker = New<TJobGpuChecker>(std::move(context), Logger);

            checker->SubscribeRunCheck(BIND_NO_PROPAGATE([this, this_ = MakeStrong(this)] {
                SetNowTime(TimePoints_.GpuCheckStartTime);
            }));

            checker->SubscribeFinishCheck(BIND_NO_PROPAGATE([this, this_ = MakeStrong(this)] {
                SetNowTime(TimePoints_.GpuCheckFinishTime);
            }));

            YT_TLOG_INFO("Starting preliminary GPU check");

            return BIND(&TJobGpuChecker::RunGpuCheck, std::move(checker))
                .AsyncVia(Invoker_)
                .Run()
                .Apply(BIND([this, this_ = MakeStrong(this)] (const TError& result) {
                    if (!result.IsOK()) {
                        auto checkError = TError(NExecNode::EErrorCode::GpuCheckCommandFailed, "Preliminary GPU check command failed")
                            .With(std::move(result));
                        THROW_ERROR checkError;
                    }

                    YT_TLOG_INFO("Preliminary GPU check command finished");
                }).AsyncVia(Invoker_));
        } else {
            YT_TLOG_INFO("No preliminary GPU check is needed");

            return OKFuture;
        }
    }

    TFuture<void> Run() override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        auto layersFuture = MakeStep<EStep::PrepareLayers>()
            .Run();

        // Both chains create volumes in the porto place, so the slot root directory
        // must be rebuilt before the chains fork. Apply network priority before the
        // GPU check, which may use RDMA.
        auto networkPriorityFuture = layersFuture
            .Apply(MakeStep<EStep::BuildSlotRootDirectory>())
            .Apply(MakeStep<EStep::ApplyNetworkPriority>());

        // This chain owns all job phase transitions.
        auto rootChainFuture = networkPriorityFuture
            .Apply(MakeStep<EStep::PrepareRootVolumes>())
            .Apply(MakeStep<EStep::PrepareNonRootVolumes>())
            .Apply(MakeStep<EStep::BindJobRootVolume>())
            .Apply(MakeStep<EStep::LinkVolumes>())
            .Apply(MakeStep<EStep::ValidateJobRootFS>())
            .Apply(MakeStep<EStep::PrepareSandboxDirectories>())
            .Apply(MakeStep<EStep::RunSetupCommand>())
            .Apply(MakeStep<EStep::RunCustomPreparations>());

        auto gpuChainFuture = networkPriorityFuture
            .Apply(MakeStep<EStep::PrepareGpuCheckVolume>())
            .Apply(MakeStep<EStep::RunGpuCheckCommand>());

        // Wait for both chains before handing their volumes to FSSecretary for cleanup.
        auto combinedFuture = AllSet(std::vector<TFuture<void>>{
            std::move(rootChainFuture),
            std::move(gpuChainFuture),
        }).Apply(BIND([networkPriorityFuture] (const std::vector<TErrorOr<void>>& results) {
            // Both chains are forked off networkPriorityFuture, so it is always set here.
            const auto& prefixResult = networkPriorityFuture.GetOrCrash();
            if (!prefixResult.IsOK()) {
                THROW_ERROR prefixResult;
            }

            std::vector<TError> errors;
            for (const auto& result : results) {
                if (!result.IsOK()) {
                    errors.push_back(result);
                }
            }

            if (errors.size() == 1) {
                THROW_ERROR errors[0];
            }

            if (!errors.empty()) {
                THROW_ERROR_EXCEPTION("Failed to build job workspace")
                    .With(errors);
            }
        }));

        return FinishRun(std::move(combinedFuture));
    }
};

TJobWorkspaceBuilderPtr CreatePortoJobWorkspaceBuilder(
    IInvokerPtr invoker,
    TJobWorkspaceBuildingContext context,
    IJobDirectoryManagerPtr directoryManager,
    TGpuManagerPtr gpuManager)
{
    return New<TPortoJobWorkspaceBuilder>(
        std::move(invoker),
        std::move(context),
        std::move(directoryManager),
        std::move(gpuManager));
}

#endif

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NExecNode
