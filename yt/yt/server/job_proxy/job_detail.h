#pragma once

#include "job.h"
#include "job_profiler.h"
#include "public.h"

#include <yt/yt/ytlib/chunk_client/chunk_reader.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_options.h>
#include <yt/yt/ytlib/chunk_client/chunk_writer.h>

#include <yt/yt/ytlib/controller_agent/public.h>

#include <yt/yt/ytlib/job_proxy/helpers.h>

#include <yt/yt/ytlib/job_prober_client/job_shell_descriptor_cache.h>

#include <yt/yt/ytlib/table_client/schemaful_reader_adapter.h>

#include <library/cpp/yt/cpu_clock/public.h>

namespace NYT::NJobProxy {

////////////////////////////////////////////////////////////////////////////////

//! Base class for all jobs inside job proxy.
class TJob
    : public IJob
{
public:
    explicit TJob(IJobHostPtr host);

    void Initialize() override;
    void PopulateInputNodeDirectory() const override;
    void PrepareExecution(const IJobProxyEnvironmentPtr& environment) override;

    std::vector<NChunkClient::TChunkId> DumpInputContext(NTransactionClient::TTransactionId transactionId) override;
    NApi::TGetJobStderrResponse GetStderr(const NApi::TGetJobStderrOptions& options = {}) override;
    std::optional<std::string> GetFailContext() override;
    std::vector<NJobAgent::TJobProfile> GetProfiles() override;
    const NControllerAgent::TCoreInfos& GetCoreInfos() const override;
    NApi::TPollJobShellResponse PollJobShell(
        const NJobProberClient::TJobShellDescriptor& jobShellDescriptor,
        const NYson::TYsonString& parameters) override;
    void GracefulAbort(TError error) override;
    void Fail(TError error) override;
    i64 GetStderrSize() const override;
    TSharedRef DumpSensors() override;
    TJobProxyOrchidInfo GetOrchidInfo() override;
    std::optional<TJobEnvironmentCpuStatistics> GetUserJobCpuStatistics() const override;
    bool HasInput() const override;

    bool HasJobTrace() const override;
    void FinalizeJobTrace() override;

    void OnProgressSaved(TInstant when) override;
    std::optional<TInstant> GetLastProgressSaveTime() override;

protected:
    const IJobHostPtr Host_;
    const TInstant StartTime_;

    TCpuInstant IOStartTime_;

    std::unique_ptr<IJobProfiler> JobProfiler_;

    NChunkClient::TClientChunkReadOptions ChunkReadOptions_;

private:
    // NB: Replicas of input chunks reach the readers via their chunk specs,
    // while hunk chunk replicas are only available through the replica cache.
    void PopulateChunkReplicaCacheWithHunkChunks() const;
};

////////////////////////////////////////////////////////////////////////////////

class TSimpleJobBase
    : public TJob
{
public:
    explicit TSimpleJobBase(IJobHostPtr host);

    void Initialize() override;

    NControllerAgent::NProto::TJobResult Run() override;

    void Cleanup() override;

    void PrepareArtifacts() override;

    double GetProgress() const override;

    std::vector<NChunkClient::TChunkId> GetFailedChunkIds() const override;
    NChunkClient::TInterruptDescriptor GetInterruptDescriptor() const override;

    i64 GetReadRowCount() const override;
    TStatistics GetStatistics() const override;

    virtual bool ShouldSendBoundaryKeys() const;

    void Interrupt() override;

protected:
    const NControllerAgent::NProto::TJobSpec& JobSpec_;
    const NControllerAgent::NProto::TJobSpecExt& JobSpecExt_;

    NChunkClient::IMultiReaderMemoryManagerPtr MultiReaderMemoryManager_;

    IProfilingMultiChunkReaderPtr Reader_;
    IProfilingMultiChunkWriterPtr Writer_;

    TSchemalessMultiChunkReaderFactory ReaderFactory_;
    TSchemalessMultiChunkWriterFactory WriterFactory_;

    i64 TotalRowCount_ = 0;

    std::atomic<bool> Initialized_ = false;
    std::atomic<bool> Interrupted_ = false;

    NChunkClient::IChunkWriter::TWriteBlocksOptions WriteBlocksOptions_;

    NTableClient::ISchemalessMultiChunkReaderPtr DoInitializeReader(
        NTableClient::TNameTablePtr nameTable,
        const NTableClient::TColumnFilter& columnFilter);

    NTableClient::ISchemalessMultiChunkWriterPtr DoInitializeWriter(
        NTableClient::TNameTablePtr nameTable,
        NTableClient::TTableSchemaPtr schema);

    virtual void InitializeReader() = 0;
    virtual void InitializeWriter() = 0;

    virtual i64 GetTotalReaderMemoryLimit() const = 0;

    NTableClient::TTableWriterConfigPtr GetWriterConfig(const NControllerAgent::NProto::TTableOutputSpec& outputSpec);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NJobProxy
