#pragma once

#include "artifact_description.h"
#include "controller_agent_connector.h"
#include "gpu_manager.h"
#include "helpers.h"
#include "job_info.h"
#include "preparation_options.h"
#include "private.h"
#include "public.h"

#include <yt/yt/server/node/job_agent/job_resource_manager.h>

#include <yt/yt/server/lib/exec_node/job_report.h>
#include <yt/yt/server/lib/exec_node/proxying_data_node_service_helpers.h>
#include <yt/yt/server/lib/exec_node/public.h>

#include <yt/yt/server/lib/controller_agent/network_project.h>

#include <yt/yt/server/lib/job_agent/public.h>
#include <yt/yt/server/lib/job_agent/structs.h>

#include <yt/yt/server/lib/misc/job_report.h>

#include <yt/yt/server/lib/scheduler/structs.h>

#include <yt/yt/ytlib/job_prober_client/public.h>

#include <yt/yt/ytlib/job_proxy/public.h>

#include <yt/yt/ytlib/scheduler/public.h>

#include <yt/yt/client/api/client.h>

#include <yt/yt/library/containers/public.h>

#include <yt/yt/library/containers/cri/public.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/yson/string.h>

#include <library/cpp/yt/memory/non_null_ptr.h>

namespace NYT::NExecNode {

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EGpuCheckType,
    (Preliminary)
    (Extra)
);

////////////////////////////////////////////////////////////////////////////////

//! Tmpfs volume as requested by the job spec.
struct TTmpfsVolumeSpec
{
    i64 Size = 0;
    std::string Path;
};

////////////////////////////////////////////////////////////////////////////////

class TJob
    : public TRefCounted
{
    struct TNameWithAddress
    {
        std::string Name;
        NNet::TIP6Address Address;
    };

public:
    DEFINE_SIGNAL(void(TJobPtr), JobPrepared);
    DEFINE_SIGNAL(void(TJobPtr), JobFinished);

public:
    TJob(
        TJobId jobId,
        TOperationId operationId,
        TAllocationPtr allocation,
        NControllerAgent::NProto::TJobSpec&& jobSpec,
        TControllerAgentDescriptor agentDescriptor,
        IBootstrap* bootstrap,
        const TJobCommonConfigPtr& commonConfig,
        TJobFSSecretaryPtr fsSecretary);

    ~TJob();

    void Start() noexcept;
    void DoStart(TErrorOr<std::vector<TNameWithAddress>>&& resolvedNodeAddresses);
    bool IsStarted() const;

    void Abort(TError error, bool graceful = false);
    void Fail(TError error);

    void OnJobProxySpawned();

    void PrepareArtifact(
        const std::string& artifactName,
        const TString& pipePath);

    void OnArtifactPreparationFailed(
        const std::string& artifactName,
        const std::string& artifactPath,
        const TError& error);

    void OnArtifactsPrepared();

    void OnJobPrepared();

    void OnResultReceived(NControllerAgent::NProto::TJobResult jobResult);

    TJobId GetId() const noexcept;
    NScheduler::TAllocationId GetAllocationId() const;
    bool IsEvicted() const;

    TOperationId GetOperationId() const;

    IInvokerPtr GetInvoker() const;

    const TControllerAgentDescriptor& GetControllerAgentDescriptor() const;

    void UpdateControllerAgentDescriptor(TControllerAgentDescriptor agentDescriptor);

    TInstant GetControllerAgentResetTime() const;

    EJobType GetType() const;

    std::string GetAuthenticatedUser() const;

    NControllerAgent::NProto::TJobSpec GetSpec() const;

    const std::vector<int>& GetPorts() const;

    std::optional<int> GetJobProxyRpcServerPort() const;

    EJobState GetState() const;

    TInstant GetCreationTime() const;

    NJobAgent::TTimeStatistics GetTimeStatistics() const;

    std::optional<TInstant> GetStartTime() const;

    EJobPhase GetPhase() const;

    int GetSlotIndex() const;

    NClusterNode::TJobResources GetResourceUsage() const;
    bool IsGpuRequested() const;

    const TError& GetJobError() const;
    NControllerAgent::NProto::TJobResult GetResult() const;

    bool HasRpcProxyInJobProxy() const;

    double GetProgress() const;

    void SetResourceUsage(const NClusterNode::TJobResources& newUsage);

    void SetProgress(double progress);

    i64 GetStderrSize() const;

    void SetStderrSize(i64 value);

    void SetStderr(const std::string& value);

    void SetFailContext(const std::string& value);

    void AddProfile(NJobAgent::TJobProfile value);

    void SetCoreInfos(NControllerAgent::TCoreInfos value);

    const NJobAgent::TArtifactStatistics& GetArtifactStatistics() const;

    bool HasJobProxyStatistics() const;
    NYson::TYsonString GetStatistics() const;
    NYson::TYsonString GetStatisticsForHeartbeat(NControllerAgent::EJobStatisticsWireFlags wireFlags) const;
    void FillStatisticsForHeartbeat(
        TNonNullPtr<NControllerAgent::NProto::TJobStatus> status,
        NControllerAgent::EJobStatisticsWireFlags wireFlags) const;
    NChunkClient::NProto::TDataStatistics GetTotalInputDataStatistics() const;
    std::vector<NChunkClient::NProto::TDataStatistics> GetOutputDataStatistics() const;

    TInstant GetStatisticsLastSendTime() const;

    void ResetStatisticsLastSendTime();

    void UpdateUserJobMonitoring();

    void SetStatistics(
        const NYson::TYsonString& statisticsYson,
        NChunkClient::NProto::TDataStatistics inputDataStatistics,
        std::vector<NChunkClient::NProto::TDataStatistics> outputDataStatistics);

    TBriefJobInfo GetBriefInfo() const;
    NYTree::IYPathServicePtr GetOrchidService();

    std::vector<NChunkClient::TChunkId> DumpInputContext(NTransactionClient::TTransactionId transactionId);

    std::optional<NApi::TGetJobStderrResponse> GetStderr(const NApi::TGetJobStderrOptions& options);

    std::optional<std::string> GetFailContext();

    const NControllerAgent::TCoreInfos& GetCoreInfos();

    NApi::TPollJobShellResponse PollJobShell(
        const NJobProberClient::TJobShellDescriptor& jobShellDescriptor,
        const NYson::TYsonString& parameters);

    void HandleJobReport(NExecNode::TNodeJobReport&& jobReport);

    // NB(bystrovserg): Should be called only at the end of job as it clears input_node_directory.
    void ReportSpec();

    void ReportStderr();

    void ReportFailContext();

    void ReportProfile();

    // Report statistics if enough time has passed since last report.
    void TryReportStatistics();

    NYson::TYsonString BuildArchiveFeatures() const;

    void SetHasJobTrace(bool value);
    void SetHasGpuCheckStderr(bool value);

    void AbortJobAfterInterruptionCallFailed(TError internalError);

    void DoInterrupt(
        TDuration timeout,
        NScheduler::EInterruptionReason interruptionReason,
        std::optional<std::string> preemptionReason,
        const std::optional<NScheduler::TPreemptedFor>& preemptedFor);

    void DoFail(TError error);

    void RequestGracefulAbort(TError error);
    void DoRequestGracefulAbort(TError error);

    bool GetStored() const;
    void SetStored();
    bool ShouldResend(TDuration maxDelay) const;
    TFuture<void> GetStoredEvent() const;

    void SetLastProgressSaveTime(TInstant when);
    std::optional<TInstant> GetLastProgressSaveTime();

    void OnEvictedFromAllocation() noexcept;
    void PrepareResourcesRelease() noexcept;

    bool IsJobProxyCompleted() const noexcept;

    bool IsInterruptible() const noexcept;

    void OnJobInterruptionTimeout(
        NScheduler::EInterruptionReason interruptionReason,
        TDuration interruptionTimeout,
        const std::optional<std::string>& preemptionReason);

    TControllerAgentConnectorPool::TControllerAgentConnectorPtr GetControllerAgentConnector() const noexcept;

    void Interrupt(
        TDuration timeout,
        NScheduler::EInterruptionReason interruptionReason,
        std::optional<std::string> preemptionReason,
        const std::optional<NScheduler::TPreemptedFor>& preemptedFor);

    NScheduler::EInterruptionReason GetInterruptionReason() const noexcept;
    bool IsInterrupted() const noexcept;
    const std::optional<NScheduler::TPreemptedFor>& GetPreemptedFor() const noexcept;

    bool IsFinished() const noexcept;
    bool IsFinishedUnsuccessfully() const noexcept;

    TFuture<void> GetCleanupFinishedEvent();

    const TAllocationPtr& GetAllocation() const noexcept;

    i64 GetJobProxyHeartbeatEpoch() const;
    bool UpdateJobProxyHearbeatEpoch(i64 epoch);

    const std::vector<TTmpfsVolumeSpec>& GetTmpfsVolumeSpecs() const noexcept;

    bool HasUserJobSpec() const noexcept;

    //! Requires the filesystem description to be configured from the job spec.
    bool HasRootVolumeLayers() const;

private:
    DECLARE_THREAD_AFFINITY_SLOT(JobThread);

    const TJobId Id_;
    const TOperationId OperationId_;
    const EJobType Type_;

    IBootstrap* const Bootstrap_;

    const NLogging::TLogger Logger;

    TAllocationPtr Allocation_;
    NJobAgent::TResourceHolderPtr ResourceHolder_;

    const NClusterNode::TJobResources InitialResourceDemand_;

    TControllerAgentAffiliationInfo ControllerAgentInfo_;
    TWeakPtr<TControllerAgentConnectorPool::TControllerAgentConnector> ControllerAgentConnector_;

    const TJobCommonConfigPtr CommonConfig_;
    const IInvokerPtr Invoker_;
    const TInstant CreationTime_;
    const NChunkClient::TTrafficMeterPtr TrafficMeter_;

    // NB(pogorelov): GuardedJobSpec_ is mutated only from job thread, so we can store reference to an object and
    // read it from job thread without lock.
    TAtomicObject<NControllerAgent::NProto::TJobSpec> GuardedJobSpec_;
    // Thread affinity: JobThread
    const NControllerAgent::NProto::TJobSpec& JobSpec_;
    const NControllerAgent::NProto::TJobSpecExt& JobSpecExt_;
    const NControllerAgent::NProto::TUserJobSpec* const UserJobSpec_;

    const NJobProxy::TJobTestingOptionsPtr JobTestingOptions_;

    const bool Interruptible_;
    const bool AbortJobIfAccountLimitExceeded_;
    //! Restrict places allowed for porto volumes and layers.
    const bool RestrictPortoPlace_;

    const bool HasUserJobSpec_;

    const std::vector<TTmpfsVolumeSpec> TmpfsVolumeSpecs_;

    THashSet<std::string> RequestedMonitoringSensors_;

    // Used to terminate artifacts downloading in case of cancelation.
    TFuture<void> ArtifactsFuture_ = OKFuture;
    TFuture<void> WorkspaceBuildingFuture_ = OKFuture;

    double Progress_ = 0.0;
    i64 StderrSize_ = 0;

    std::optional<std::string> Stderr_;
    std::optional<std::string> FailContext_;
    std::vector<NJobAgent::TJobProfile> Profiles_;
    std::optional<NJobAgent::TJobProfile> JobProxyPeakMemoryProfile_;
    NControllerAgent::TCoreInfos CoreInfos_;

    bool FailRequested_ = false;

    bool InterruptionRequested_ = false;
    NConcurrency::TDelayedExecutorCookie InterruptionTimeoutCookie_;
    TInstant InterruptionDeadline_;

    bool GracefulAbortRequested_ = false;

    NYson::TYsonString StatisticsYson_ = NYson::TYsonString(TStringBuf("{}"));
    NYson::TYsonString StatisticsWithoutDataYson_ = NYson::TYsonString(TStringBuf("{}"));
    mutable NYson::TYsonString CompactStatisticsYson_;
    mutable NYson::TYsonString CompactStatisticsWithoutDataYson_;
    bool HasJobProxyStatistics_ = false;
    //! Data statistics included in the full StatisticsYson_.
    //! Output statistics cover the first FullYsonOutputTableCount_ tables.
    bool HasInputDataStatisticsInFullYson_ = false;
    int FullYsonOutputTableCount_ = 0;
    //! Captured from the configuration passed to job proxy.
    std::optional<int> StatisticsOutputTableCountLimit_;

    using TGpuStatisticsWithUpdateTime = std::pair<TGpuStatistics, std::optional<TInstant>>;
    std::vector<TGpuStatisticsWithUpdateTime> GpuStatistics_;
    NChunkClient::NProto::TDataStatistics TotalInputDataStatistics_;
    std::vector<NChunkClient::NProto::TDataStatistics> OutputDataStatistics_;
    //! Last time statistics were sent to controller agent.
    TInstant StatisticsLastSendTime_ = TInstant::Now();
    //! Last time statistics were reported to operations archive.
    TInstant StatisticsLastArchiveReportTime_ = TInstant::Now();

    NProfiling::TBufferedProducerPtr UserJobSensorProducer_;

    NServer::TExecAttributes ExecAttributes_;

    std::optional<int> ExitCode_;
    std::optional<TError> Error_;
    std::optional<NControllerAgent::NProto::TJobResultExt> JobResultExtension_;

    std::optional<TInstant> PreparationStartTime_;
    std::optional<TInstant> NodeDirectoryPreparationStartTime_;
    std::optional<TInstant> ArtifactsDownloadStartTime_;
    std::optional<TInstant> ArtifactsDownloadedTime_;
    std::optional<TInstant> StartTime_;
    std::optional<TInstant> ExecStartTime_;
    std::optional<TInstant> FinishTime_;
    std::optional<TInstant> ResultReceivedTime_;

    std::optional<TInstant> PrepareLayersStartTime_;
    std::optional<TInstant> PrepareLayersFinishTime_;

    std::optional<TInstant> PrepareRootVolumeStartTime_;
    std::optional<TInstant> PrepareRootVolumeFinishTime_;

    std::optional<TInstant> PrepareNonRootVolumesStartTime_;
    std::optional<TInstant> PrepareNonRootVolumesFinishTime_;

    std::optional<TInstant> PrepareGpuCheckVolumeStartTime_;
    std::optional<TInstant> PrepareGpuCheckVolumeFinishTime_;

    std::optional<TInstant> LinkVolumesStartTime_;
    std::optional<TInstant> LinkVolumesFinishTime_;

    std::optional<TInstant> ValidateRootFSStartTime_;
    std::optional<TInstant> ValidateRootFSFinishTime_;

    std::optional<TInstant> PreliminaryGpuCheckStartTime_;
    std::optional<TInstant> PreliminaryGpuCheckFinishTime_;

    std::optional<TInstant> ExtraGpuCheckStartTime_;
    std::optional<TInstant> ExtraGpuCheckFinishTime_;

    i64 MaxDiskUsage_ = 0;

    int SetupCommandCount_ = 0;

    std::optional<NControllerAgent::TNetworkProject> NetworkProject_;

    std::atomic<bool> UseJobInputCache_ = false;

    TAtomicObject<THashMap<NChunkClient::TChunkId, TRefCountedChunkSpecPtr>> ProxiableChunks_;

    bool IsGpuRequested_;

    EJobState JobState_ = EJobState::Waiting;
    // NB(pogorelov): We change job phase only from job thread.
    std::atomic<EJobPhase> JobPhase_ = EJobPhase::Created;

    NServer::TJobEvents JobEvents_;

    i64 JobProxyHearbeatEpoch_ = -1;

    NScheduler::EInterruptionReason InterruptionReason_ = NScheduler::EInterruptionReason::None;
    std::optional<NScheduler::TPreemptedFor> PreemptedFor_;

    //! True if agent asked to store this job.
    bool Stored_ = false;
    TInstant JobResendBackoffStartTime_;
    TPromise<void> StoredEventPromise_ = NewPromise<void>();

    TPromise<void> CleanupFinished_ = NewPromise<void>();

    YT_DECLARE_SPIN_LOCK(TSpinLock, JobProbeLock_);
    NJobProxy::IJobProbePtr JobProbe_;

    NRpc::IChannelPtr JobProxyChannel_;

    std::vector<TNameWithAddress> ResolvedNodeAddresses_;
    TNetworkAttributes NetworkAttributes_;

    // Artifact statistics.
    NJobAgent::TArtifactStatistics ArtifactStatistics_;

    std::vector<TFuture<void>> ArtifactPrepareFutures_;

    bool JobProxyCompleted_ = false;

    bool Started_ = false;

    std::optional<TInstant> LastProgressSaveTime_;

    // IO statistics.
    i64 BytesRead_ = 0;
    i64 BytesWritten_ = 0;
    i64 IORequestsRead_ = 0;
    i64 IORequestsWritten_ = 0;

    // Tracing.
    NTracing::TTraceContextPtr TraceContext_;
    NTracing::TTraceContextFinishGuard FinishGuard_;

    const IJobInputCachePtr JobInputCache_;

    TJobFSSecretaryPtr FSSecretary_;

    //! Interrupts this job on an NBD device error. Subscribed to each of the job's
    //! NBD devices once its artifacts are prepared; the same instance is used to
    //! unsubscribe on cleanup.
    TCallback<void(const TError&)> NbdErrorInterrupter_;

    bool HasJobTrace_ = false;
    bool HasGpuCheckStderr_ = false;

    NYTree::IYPathServicePtr CreateStaticOrchidService();
    NYTree::IYPathServicePtr CreateJobProxyOrchidService();
    NYTree::IYPathServicePtr CreateDynamicOrchidService();
    NYTree::IYPathServicePtr CreatePreliminaryGpuCheckOrchidService();
    NYTree::IYPathServicePtr CreateTestingOrchidService();

    // Helpers.

    template <class... U>
    void AddJobEvent(U&&... u);

    void SetJobState(EJobState state);

    void SetJobPhase(EJobPhase phase);

    void ValidateJobRunning() const;

    void StartUserJobMonitoring();

    void ReportJobInterruptionInfo(
        TInstant time,
        TDuration timeout,
        NScheduler::EInterruptionReason interruptionReason,
        const std::optional<std::string>& preemptionReason,
        const std::optional<NScheduler::TPreemptedFor>& preemptedFor);

    void DoSetResult(TError error);

    void DoSetResult(
        TError error,
        std::optional<NControllerAgent::NProto::TJobResultExt> jobResultExtension,
        bool receivedFromJobProxy);

    bool HandleFinishingPhase();

    void ValidateJobPhase(EJobPhase expectedPhase) const;

    //! Remove heavy fields (e.g. input_node_directory) from the job spec.
    //! Can be called only at the end of the job.
    void TrimJobSpec();

    // Event handlers.
    void OnNodeDirectoryPrepared(TErrorOr<std::unique_ptr<NNodeTrackerClient::NProto::TNodeDirectory>>&& protoNodeDirectoryOrError);

    void OnArtifactsDownloaded(const TErrorOr<std::vector<TArtifactPtr>>& errorOrArtifacts);

    void OnSandboxDirectoriesPrepared(const TError& error);

    void OnVolumePrepared(const TErrorOr<IVolumePtr>& volumeOrError);

    void OnSetupCommandsFinished(const TError& error);

    std::vector<NContainers::TDevice> GetGpuDevices() const;

    bool IsFullHostGpuJob() const;

    void PrepareWorkspace();

    IUserSlotPtr GetUserSlot() const;
    std::vector<TGpuSlotPtr> GetGpuSlots() const;

    TFuture<void> RunGpuCheckCommand(
        const TString& gpuCheckBinaryPath,
        std::vector<std::string> gpuCheckBinaryArgs,
        EGpuCheckType gpuCheckType);

    void OnGpuCheckCommandFinished(const TError& error);

    void OnExtraGpuCheckCommandFinished(const TError& error);

    void RunJobProxy();

    void OnJobProxyPreparationTimeout();

    void OnJobPreparationTimeout(TDuration prepareTimeLimit, bool fatal);

    void OnWaitingForCleanupTimeout();

    void OnCleanupTimeout();

    void OnJobProxyFinished(const TError& error);

    template <class TSourceTag, class TCallback>
    void GuardedAction(const TSourceTag& sourceTag, const TCallback& action);

    void OnWorkspacePreparationFinished(TJobWorkspaceBuilderPtr workspaceBuilder, const TError& error);

    // Stop job proxy and Porto containers.
    TFuture<void> StopJobProxy();

    // Finalization.
    void Cleanup();

    void SubscribeJobToNbdDevices();
    void UnsubscribeJobFromNbdDevices();

    // Preparation.
    std::unique_ptr<NNodeTrackerClient::NProto::TNodeDirectory> PrepareNodeDirectory();

    NJobProxy::TJobProxyInternalConfigPtr CreateConfig();
    std::vector<NJobProxy::TBindConfigPtr> GetRootFSBindConfigs();

    std::vector<NContainers::TBind> GetRootFSBinds();

    TNetworkAttributes BuildNetworkAttributes(NControllerAgent::TNetworkProject networkProject) const;

    TArtifactDownloadContext MakeArtifactDownloadContext();

    // Start async artifacts download.
    TFuture<std::vector<TArtifactPtr>> DownloadArtifacts();

    // Analyse results.
    static TError BuildJobProxyError(const TError& spawnError);

    NContainers::NCri::TCriAuthConfigPtr BuildDockerAuthConfig();

    void BuildVirtualSandbox();

    TUserSandboxOptions BuildUserSandboxOptions();

    std::optional<NScheduler::EAbortReason> DeduceAbortReason();

    bool IsFatalError(const TError& error);

    void EnrichStatisticsWithGpuInfo(TStatistics* statistics, const std::vector<TGpuSlotPtr>& gpuSlots);
    void EnrichStatisticsWithRdmaDeviceInfo(TStatistics* statistics);
    void EnrichStatisticsWithDiskInfo(TStatistics* statistics);
    void EnrichStatisticsWithArtifactsInfo(TStatistics* statistics);

    void UpdateIOStatistics(const TStatistics& statistics);

    void UpdateFileArtifactStatistics(
        i64 compressedDataSize,
        ECacheEventType cacheEventType);

    std::vector<TShellCommandConfigPtr> GetSetupCommands();

    NContainers::TRootFS MakeWritableRootFS();
    NContainers::TRootFS MakeWritableGpuCheckRootFS();

    TNodeJobReport MakeDefaultJobReport();

    void InitializeJobProbe();

    void InitializeJobProxyLogging();

    void ResetJobProbe();

    NJobProxy::IJobProbePtr GetJobProbeOrThrow();

    void ReportJobProxyProcessFinish(const TError& error);

    bool NeedGpuLayers();

    bool NeedGpu();

    bool NeedsGpuCheck() const;

    TGpuCheckOptions GetGpuCheckOptions() const;

    void CollectSensorsFromStatistics(NProfiling::ISensorWriter* writer);
    void CollectSensorsFromGpuAndRdmaDeviceInfo(NProfiling::ISensorWriter* writer);

    TFuture<TSharedRef> DumpSensors();

    void Terminate(EJobState finalState, TError error);

    bool Finalize(
        std::optional<EJobState> finalJobState,
        TError error,
        std::optional<NControllerAgent::NProto::TJobResultExt> jobResultExtension,
        bool byJobProxyCompletion);
    void Finalize(TError error);
    void Finalize(EJobState finalState, TError error);

    void OnJobFinalized();

    bool HasInput() const;

    void UpdateStatisticsYson(TStatistics statisticsWithoutData);

    void DeduceAndSetFinishedJobState();

    static std::vector<TTmpfsVolumeSpec> ParseTmpfsVolumeSpecs(
        const NControllerAgent::NProto::TUserJobSpec* maybeUserJobSpec);
};

DEFINE_REFCOUNTED_TYPE(TJob)

////////////////////////////////////////////////////////////////////////////////

TJobPtr CreateJob(
    NJobTrackerClient::TJobId jobId,
    NJobTrackerClient::TOperationId operationId,
    TAllocationPtr allocation,
    NControllerAgent::NProto::TJobSpec&& jobSpec,
    TControllerAgentDescriptor agentDescriptor,
    IBootstrap* bootstrap,
    const TJobCommonConfigPtr& commonConfig,
    TJobFSSecretaryPtr fsSecretary);

////////////////////////////////////////////////////////////////////////////////

void FillJobStatus(NControllerAgent::NProto::TJobStatus* status, const TJobPtr& schedulerJob);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NExecNode
