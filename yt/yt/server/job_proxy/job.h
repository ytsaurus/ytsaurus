#pragma once

#include "public.h"

#include <yt/yt/server/job_proxy/environment.h>

#include <yt/yt/server/lib/job_proxy/job_probe.h>
#include <yt/yt/server/lib/job_proxy/orchid.h>

#include <yt/yt/server/lib/misc/job_report.h>

#include <yt/yt/ytlib/api/native/connection.h>
#include <yt/yt/ytlib/api/native/public.h>

#include <yt/yt/ytlib/chunk_client/chunk_reader_statistics.h>
#include <yt/yt/ytlib/chunk_client/data_slice_descriptor.h>
#include <yt/yt/ytlib/chunk_client/public.h>

#include <yt/yt/ytlib/controller_agent/proto/job.pb.h>

#include <yt/yt/ytlib/distributed_chunk_session_client/session_pool.h>

#include <yt/yt/ytlib/job_proxy/job_spec_helper.h>
#include <yt/yt/ytlib/job_proxy/profiling_writer.h>

#include <yt/yt/ytlib/node_tracker_client/public.h>

#include <yt/yt/ytlib/scheduler/cluster_name.h>

#include <yt/yt/ytlib/scheduler/proto/resources.pb.h>

#include <yt/yt/library/containers/porto_resource_tracker.h>

#include <yt/yt/client/chunk_client/data_statistics.h>
#include <yt/yt/client/chunk_client/timing_statistics.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/rpc/public.h>

#include <yt/yt/core/net/connection.h>

#include <yt/yt/core/misc/statistics.h>

namespace NYT::NJobProxy {

////////////////////////////////////////////////////////////////////////////////

struct TJobSpecEnvironmentOptions
{
    bool EnablePortoMemoryTracking = false;
    bool EnableCoreDumps = false;
    bool EnableGpuCoreDumps = false;
    NContainers::EEnablePorto EnablePorto = NContainers::EEnablePorto::None;
    std::optional<int> TargetUserId;
    i64 ThreadLimit;
};

//! Represents a context for running jobs inside job proxy.
struct IJobHost
    : public virtual TRefCounted
{
    virtual TJobProxyInternalConfigPtr GetConfig() const = 0;
    virtual IUserJobEnvironmentPtr CreateUserJobEnvironment(const TJobSpecEnvironmentOptions& options) const = 0;

    virtual NJobTrackerClient::TOperationId GetOperationId() const = 0;
    virtual NJobTrackerClient::TJobId GetJobId() const = 0;

    virtual const IJobSpecHelperPtr& GetJobSpecHelper() const = 0;

    virtual void SetUserJobMemoryUsage(i64 memoryUsage) = 0;

    virtual bool UpdateOomScoreAdj(pid_t pid, int* mutableExpectedScoreAdj, int desiredScoreAdj) = 0;

    virtual void ReleaseNetwork() = 0;

    virtual std::string GetAuthenticatedUser() const = 0;

    virtual std::string GetLocalHostName() const = 0;

    virtual NApi::NNative::IClientPtr GetClient() const = 0;

    virtual void OnPrepared() = 0;

    virtual void PrepareArtifact(
        const std::string& artifactName,
        const std::string& pipePath) = 0;
    virtual void OnArtifactPreparationFailed(
        const std::string& artifactName,
        const std::string& artifactPath,
        const TError& error) = 0;

    virtual void OnJobMemoryThrashing() = 0;

    virtual const NChunkClient::TMultiChunkReaderHostPtr& GetChunkReaderHost() const = 0;

    virtual NChunkClient::IBlockCachePtr GetReaderBlockCache() const = 0;
    virtual NChunkClient::IBlockCachePtr GetWriterBlockCache() const = 0;

    virtual const NNodeTrackerClient::TNodeDescriptor& LocalDescriptor() const = 0;

    virtual NLogging::TLogger GetLogger() const = 0;

    virtual NRpc::IServerPtr GetRpcServer() const = 0;

    virtual std::string GetPreparationPath() const = 0;
    virtual std::string GetSlotPath() const = 0;
    virtual std::string GetJobProxyUnixDomainSocketPath() const = 0;
    virtual std::string GetJobProxyGrpcUnixDomainSocketPath() const = 0;
    virtual std::string GetJobProxyHttpUnixDomainSocketPath() const = 0;

    virtual NChunkClient::TTrafficMeterPtr GetTrafficMeter() const = 0;
    virtual NChunkClient::TJobIoMeterPtr GetJobIoMeter() const = 0;

    virtual NConcurrency::IThroughputThrottlerPtr GetInBandwidthThrottler(const NScheduler::TClusterName& clusterName) const = 0;
    virtual NConcurrency::IThroughputThrottlerPtr GetOutBandwidthThrottler() const = 0;
    virtual NConcurrency::IThroughputThrottlerPtr GetOutRpsThrottler() const = 0;
    virtual NConcurrency::IThroughputThrottlerPtr GetUserJobContainerCreationThrottler() const = 0;

    virtual std::string AdjustPath(const std::string& path) const = 0;

    virtual IInvokerPtr GetControlInvoker() const = 0;

    virtual NApi::NNative::IConnectionPtr CreateNativeConnection(
        NApi::NNative::TConnectionCompoundConfigPtr config,
        NApi::NNative::TConnectionOptions options = {}) const = 0;

    virtual TFuture<NDistributedChunkSessionClient::TSessionDescriptor> GetShuffleWriteSession(
        int partitionIndex,
        std::optional<NChunkClient::TSessionId> excludedSessionId) const = 0;
};

DEFINE_REFCOUNTED_TYPE(IJobHost)

////////////////////////////////////////////////////////////////////////////////

struct IJob
    : public IJobProbe
{
    virtual void Initialize() = 0;
    virtual void PopulateInputNodeDirectory() const = 0;

    virtual void PrepareExecution(const IJobProxyEnvironmentPtr& environment) = 0;
    virtual NControllerAgent::NProto::TJobResult Run() = 0;

    //! Tries to clean up (e.g. user processes), best effort guarantees.
    //! Used during abnormal job proxy termination.
    virtual void Cleanup() = 0;

    virtual void PrepareArtifacts() = 0;

    virtual std::vector<NChunkClient::TChunkId> GetFailedChunkIds() const = 0;
    virtual NChunkClient::TInterruptDescriptor GetInterruptDescriptor() const = 0;

    //! Returns the input row count without collecting full job statistics.
    virtual i64 GetReadRowCount() const = 0;

    virtual double GetProgress() const = 0;

    virtual i64 GetStderrSize() const = 0;

    virtual std::optional<std::string> GetFailContext() = 0;

    virtual std::vector<NJobAgent::TJobProfile> GetProfiles() = 0;

    virtual const NControllerAgent::TCoreInfos& GetCoreInfos() const = 0;

    virtual std::optional<TJobEnvironmentCpuStatistics> GetUserJobCpuStatistics() const = 0;

    virtual TJobProxyOrchidInfo GetOrchidInfo() = 0;

    virtual bool HasJobTrace() const = 0;

    //! TODO(bystrovserg): Use it after adding Close() method in archive reporter.
    virtual void FinalizeJobTrace() = 0;

    virtual void OnProgressSaved(TInstant when) = 0;
    virtual std::optional<TInstant> GetLastProgressSaveTime() = 0;

    //! Schematized subset which is more or less common among different kinds of jobs.
    //! Used to reduce boilerplate in job implementations and to explicitly specify
    //! variadic-size statistics kinds (namely, #OutputStatistics and #ChunkWriterStatistics).
    struct TStatistics
    {
        NYT::TStatistics Statistics;
        //! Per-output chunk writer statistics; this field is truncated when producing final job statistics,
        //! but the original statistics is sent as a separate protobuf field.
        std::vector<NChunkClient::TChunkWriterStatisticsPtr> ChunkWriterStatistics;
        NChunkClient::TTimingStatistics TimingStatistics;
        std::vector<TWriterTimingStatistics> WriterTimingStatistics;

        struct TPipeStatistics
        {
            NNet::TConnectionStatistics ConnectionStatistics;
            i64 Bytes = 0;
        };

        struct TStreamStatistics
        {
            NChunkClient::NProto::TDataStatistics DataStatistics;
            NChunkClient::TCodecStatistics CodecStatistics;
        };

        TStreamStatistics TotalInputStatistics;
        //! Per-output stream statistics; this field is truncated when producing final job statistics,
        //! but the original data statistics is sent as a separate protobuf field.
        std::vector<TStreamStatistics> OutputStatistics;

        struct TMultiPipeStatistics
        {
            std::optional<TPipeStatistics> InputPipeStatistics;
            std::vector<TPipeStatistics> OutputPipeStatistics;
            TPipeStatistics TotalOutputPipeStatistics;
        };

        std::optional<TMultiPipeStatistics> PipeStatistics;

        struct TLatencyStatistics
        {
            std::optional<TDuration> InputTimeToFirstReadBatch;
            std::optional<TDuration> InputTimeToFirstWrittenBatch;
            std::vector<std::optional<TDuration>> OutputTimeToFirstReadBatch;
        };

        TLatencyStatistics LatencyStatistics = {};

        NChunkClient::TChunkReaderStatisticsPtr RemoteCopyChunkReaderStatistics;
    };

    virtual TStatistics GetStatistics() const = 0;

    virtual bool HasInput() const = 0;
};

DEFINE_REFCOUNTED_TYPE(IJob)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NJobProxy
