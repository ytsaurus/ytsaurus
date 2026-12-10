#pragma once

#include "environment.h"
#include "job.h"
#include "private.h"
#include "public.h"

#include <yt/yt/server/lib/exec_node/proxying_data_node_service_helpers.h>
#include <yt/yt/server/lib/exec_node/supervisor_service_proxy.h>

#include <yt/yt/server/lib/job_proxy/job_probe.h>

#include <yt/yt/ytlib/api/native/public.h>

#include <yt/yt/ytlib/auth/public.h>

#include <yt/yt/ytlib/job_prober_client/job_shell_descriptor_cache.h>

#include <yt/yt/ytlib/controller_agent/proto/job.pb.h>

#include <yt/yt/ytlib/scheduler/cluster_name.h>

#include <yt/yt/library/containers/porto_resource_tracker.h>

#include <yt/yt/client/node_tracker_client/node_directory.h>

#include <yt/yt/library/profiling/solomon/exporter.h>

#include <yt/yt/core/concurrency/public.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/misc/statistics.h>

#include <library/cpp/yt/memory/atomic_intrusive_ptr.h>

#include <library/cpp/yt/system/atomic_object.h>

namespace NYT::NJobProxy {

////////////////////////////////////////////////////////////////////////////////

class TJobProxy
    : public IJobHost
    , public IJobProbe
{
public:
    TJobProxy(
        TJobProxyInternalConfigPtr config,
        NJobTrackerClient::TOperationId operationId,
        NJobTrackerClient::TJobId jobId);

    //! Runs the job. Blocks until the job is complete.
    void Run();

    IInvokerPtr GetControlInvoker() const override;

    std::vector<NChunkClient::TChunkId> DumpInputContext(NTransactionClient::TTransactionId) override;
    NApi::TGetJobStderrResponse GetStderr(const NApi::TGetJobStderrOptions& options) override;
    NApi::TPollJobShellResponse PollJobShell(
        const NJobProberClient::TJobShellDescriptor& jobShellDescriptor,
        const NYson::TYsonString& parameters) override;
    void Interrupt() override;
    void GracefulAbort(TError error) override;
    void Fail(TError error) override;
    TSharedRef DumpSensors() override;

    NJobTrackerClient::TJobId GetJobId() const override;

    std::string GetAuthenticatedUser() const override;

    std::string GetLocalHostName() const override;

    NRpc::IServerPtr GetRpcServer() const override;

    std::string GetPreparationPath() const override;
    std::string GetSlotPath() const override;
    std::string GetJobProxyUnixDomainSocketPath() const override;
    std::string GetJobProxyGrpcUnixDomainSocketPath() const override;
    std::string GetJobProxyHttpUnixDomainSocketPath() const override;
    std::string AdjustPath(const std::string& path) const override;

    NChunkClient::TTrafficMeterPtr GetTrafficMeter() const override;
    NChunkClient::TJobIoMeterPtr GetJobIoMeter() const override;

    NConcurrency::IThroughputThrottlerPtr GetInBandwidthThrottler(const NScheduler::TClusterName& clusterName) const override;
    NConcurrency::IThroughputThrottlerPtr GetOutBandwidthThrottler() const override;
    NConcurrency::IThroughputThrottlerPtr GetOutRpsThrottler() const override;
    NConcurrency::IThroughputThrottlerPtr GetUserJobContainerCreationThrottler() const override;

    TFuture<NDistributedChunkSessionClient::TSessionDescriptor> GetShuffleWriteSession(
        int partitionIndex,
        std::optional<NChunkClient::TSessionId> excludedSessionId) const override;

    NApi::NNative::IConnectionPtr CreateNativeConnection(
        NApi::NNative::TConnectionCompoundConfigPtr config,
        NApi::NNative::TConnectionOptions options = {}) const override;

    TDuration GetSpentCpuTime() const;

    bool TrySetCpuGuarantee(double cpuShare);

    void OnProgressSaved(TInstant when);

private:
    DECLARE_THREAD_AFFINITY_SLOT(JobThread);

    const TJobProxyInternalConfigPtr Config_;
    const NJobTrackerClient::TOperationId OperationId_;
    const NJobTrackerClient::TJobId JobId_;

    //! Can be forever null if running in non-Porto environment.
    TAtomicIntrusivePtr<IJobProxyEnvironment> JobProxyEnvironment_;

    TCpuMonitorPtr CpuMonitor_;

    NTracing::TTraceContextPtr RootSpan_;

    // Job proxy memory reserve (= memory limit after multiplication by
    // job proxy memory reserve factor) by the scheduler.
    i64 JobProxyMemoryReserve_ = 0;
    i64 JobProxyEstimatedMemory_ = 0;
    // Job proxy peak memory usage.
    std::atomic<i64> JobProxyMaxMemoryUsage_ = 0;
    // Job proxy cumulative memory usage in bytes * seconds.
    std::atomic<i64> CumulativeMemoryUsageMBSec_ = 0;
    TInstant LastMemoryMeasureTime_;
    // If this limit for job proxy memory overcommit is exceeded, the job proxy is terminated.
    std::optional<i64> JobProxyMemoryOvercommitLimit_;

    std::atomic<i64> UserJobCurrentMemoryUsage_ = 0;

    std::atomic<bool> Prepared_ = false;

    // Job proxy and possibly user job peak memory usage.
    i64 TotalMaxMemoryUsage_ = 0;

    // Memory reserve approved by the node.
    std::atomic<i64> ApprovedMemoryReserve_ = 0;
    std::atomic<i64> RequestedMemoryReserve_ = 0;

    std::atomic<i32> NetworkUsage_ = 0;

    std::atomic<double> CpuGuarantee_ = 0;

    const NConcurrency::TActionQueuePtr JobThread_;
    const NConcurrency::TActionQueuePtr ControlThread_;

    const NLogging::TLogger Logger;

    NNodeTrackerClient::TNodeDescriptor LocalDescriptor_;

    // Local servers accessible only via Unix domain sockets.
    NRpc::IServerPtr RpcServer_;
    NRpc::IServerPtr PrivateRpcServer_;
    NRpc::IServerPtr GrpcServer_;
    NRpc::IServerPtr HttpServer_;

    // Public RPC server that listens on TCP port for external access.
    // Separated from the private server to limit exposed services.
    NRpc::IServerPtr PublicRpcServer_;

    NConcurrency::IThreadPoolPtr ApiServiceThreadPool_;

    NRpc::IChannelPtr SupervisorChannel_;
    std::unique_ptr<NExecNode::TSupervisorServiceProxy> SupervisorProxy_;
    std::unique_ptr<NExecNode::TSupervisorServiceProxy> RetryingSupervisorProxy_;

    NApi::NNative::IClientPtr Client_;

    NConcurrency::TPeriodicExecutorPtr HeartbeatExecutor_;
    TFuture<void> LastHeartbeatFuture_ = OKFuture;
    NConcurrency::TPeriodicExecutorPtr MemoryWatchdogExecutor_;
    TFuture<void> LastResourceUpdateFuture_ = OKFuture;

    TAtomicObject<TFuture<void>> AbortFuture_;

    TDuration RefCountedTrackerLogPeriod_;
    TInstant LastRefCountedTrackerLogTime_;
    i64 LastLoggedJobProxyMaxMemoryUsage_ = 0;
    i64 LastProfiledJobProxyMaxMemoryUsage_ = 0;

    THashMap<NChunkClient::TChunkId, NExecNode::TRefCountedChunkSpecPtr> ChunkIdToOriginalSpec_;

    TAtomicIntrusivePtr<IJob> Job_;

    IJobSpecHelperPtr JobSpecHelper_;

    std::vector<int> Ports_;
    std::optional<int> JobProxyRpcServerPort_;

    NChunkClient::TTrafficMeterPtr TrafficMeter_;
    NChunkClient::TJobIoMeterPtr JobIoMeter_;

    mutable THashMap<NScheduler::TClusterName, NConcurrency::IThroughputThrottlerPtr> InBandwidthThrottlers_;
    YT_DECLARE_SPIN_LOCK(TSpinLock, InBandwidthThrottlersSpinLock_);

    NConcurrency::IThroughputThrottlerPtr OutBandwidthThrottler_;
    NConcurrency::IThroughputThrottlerPtr OutRpsThrottler_;
    NConcurrency::IThroughputThrottlerPtr UserJobContainerCreationThrottler_;

    NChunkClient::IBlockCachePtr ReaderBlockCache_;

    NProfiling::TSolomonExporterPtr SolomonExporter_;

    NAuth::ITvmBridgePtr TvmBridge_;

    NYTree::IMapNodePtr OrchidRoot_;

    i64 HeartbeatEpoch_ = 0;

    NChunkClient::TMultiChunkReaderHostPtr MultiChunkReaderHost_;

    std::optional<int> OomScoreAdj_;

    TFuture<TString> JobProxyPeakMemoryProfile_;

    NYTree::IYPathServicePtr CreateOrchidService();
    void InitializeOrchid();

    void UpdateCumulativeMemoryUsage(i64 memoryUsage);

    void SetCpuGuarantee(double cpuGuarantee);

    void SetJob(IJobPtr job);
    IJobPtr FindJob() const;
    IJobPtr GetJobOrThrow();

    void SetJobProxyEnvironment(IJobProxyEnvironmentPtr environment);
    IJobProxyEnvironmentPtr FindJobProxyEnvironment() const;

    void EnableRpcProxyInJobProxy(int rpcProxyWorkerThreadPoolSize, bool enableShuffleService);

    void DoRun();
    NControllerAgent::NProto::TJobResult RunJob();

    void SendHeartbeat();
    void OnHeartbeatResponse(const TError& error);

    void LogJobSpec(NControllerAgent::NProto::TJobSpec jobSpec);
    void RetrieveJobSpec();
    void ReportResult(
        const NControllerAgent::NProto::TJobResult& result,
        TInstant startTime,
        TInstant finishTime);

    void InitializeChunkReaderHost();

    IJob::TStatistics GetEnrichedStatistics(const IJobPtr& job) const;

    IJobPtr CreateBuiltinJob();

    TFuture<void> UpdateResourceUsage();

    void OnSpawned();
    void OnArtifactsPrepared();

    // IJobHost implementation.
    TJobProxyInternalConfigPtr GetConfig() const override;
    IUserJobEnvironmentPtr CreateUserJobEnvironment(const TJobSpecEnvironmentOptions& options) const override;
    NJobTrackerClient::TOperationId GetOperationId() const override;

    const IJobSpecHelperPtr& GetJobSpecHelper() const override;

    void SetUserJobMemoryUsage(i64 memoryUsage) override;
    void OnResourcesUpdated(i64 memoryUsage, const TError& error);

    void ReleaseNetwork() override;

    NApi::NNative::IClientPtr GetClient() const override;

    void OnPrepared() override;

    void PrepareArtifact(
        const std::string& artifactName,
        const std::string& pipePath) override;

    void OnArtifactPreparationFailed(
        const std::string& artifactName,
        const std::string& artifactPath,
        const TError& error) override;

    void OnJobMemoryThrashing() override;

    const NChunkClient::TMultiChunkReaderHostPtr& GetChunkReaderHost() const override;

    NChunkClient::IBlockCachePtr GetReaderBlockCache() const override;
    NChunkClient::IBlockCachePtr GetWriterBlockCache() const override;

    const NNodeTrackerClient::TNodeDescriptor& LocalDescriptor() const override;

    NLogging::TLogger GetLogger() const override;

    void CheckMemoryUsage();

    void FillJobResult(NControllerAgent::NProto::TJobResult* jobResult);
    void FillStderrResult(NControllerAgent::NProto::TJobResult* jobResult);

    void Abort(EJobProxyExitCode exitCode);
    void DoAbort(EJobProxyExitCode exitCode);

    void LogSystemStats() const;

    bool UpdateOomScoreAdj(pid_t pid, int* mutableExpectedScoreAdj, int desiredScoreAdj) override;
    void SetOomScoreAdj(int score);

    void OnMemoryReserveExceeded(i64 usage);
    void OnMemoryEstimationExceeded(i64 usage);

    TFuture<TString> ProfileJobProxyPeakMemory(bool runExternalSymbolizer) const;
};

DEFINE_REFCOUNTED_TYPE(TJobProxy)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NJobProxy
