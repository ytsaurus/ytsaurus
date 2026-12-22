#include "job_detail.h"

#include "private.h"

#include <yt/yt/server/lib/exec_node/helpers.h>
#include <yt/yt/server/lib/exec_node/public.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/ytlib/chunk_client/chunk_reader_host.h>
#include <yt/yt/ytlib/chunk_client/chunk_reader_statistics.h>
#include <yt/yt/ytlib/chunk_client/chunk_replica_cache.h>
#include <yt/yt/ytlib/chunk_client/dispatcher.h>
#include <yt/yt/ytlib/chunk_client/helpers.h>
#include <yt/yt/ytlib/chunk_client/parallel_reader_memory_manager.h>

#include <yt/yt/ytlib/controller_agent/proto/job.pb.h>

#include <yt/yt/ytlib/hive/cluster_directory.h>
#include <yt/yt/ytlib/hive/cluster_directory_synchronizer.h>

#include <yt/yt/ytlib/job_proxy/helpers.h>
#include <yt/yt/ytlib/job_proxy/profiling_reader.h>
#include <yt/yt/ytlib/job_proxy/profiling_writer.h>

#include <yt/yt/ytlib/table_client/granule_min_max_filter.h>
#include <yt/yt/ytlib/table_client/helpers.h>
#include <yt/yt/ytlib/table_client/schemaless_chunk_writer.h>
#include <yt/yt/ytlib/table_client/schemaless_multi_chunk_reader.h>

#include <yt/yt/library/query/base/query.h>

#include <yt/yt/client/node_tracker_client/node_directory.h>

#include <yt/yt/client/table_client/unversioned_writer.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <library/cpp/yt/cpu_clock/clock.h>

#include <library/cpp/iterator/concatenate.h>

namespace NYT::NJobProxy {

using namespace NChunkClient;
using namespace NConcurrency;
using namespace NControllerAgent;
using namespace NControllerAgent::NProto;
using namespace NTableClient;
using namespace NTransactionClient;
using namespace NYTree;
using namespace NYson;
using namespace NScheduler;
using namespace NQueryClient;
using namespace NExecNode;
using namespace NJobAgent;
using namespace NCoreDump;

using NChunkClient::NProto::TDataStatistics;
using NChunkClient::TChunkReaderStatistics;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = JobProxyLogger;

////////////////////////////////////////////////////////////////////////////////

TJob::TJob(IJobHostPtr host)
    : Host_(host)
    , StartTime_(TInstant::Now())
{
    YT_VERIFY(Host_);

    ChunkReadOptions_.WorkloadDescriptor = Host_->GetJobSpecHelper()->GetJobIOConfig()->TableReader->WorkloadDescriptor;
    ChunkReadOptions_.ChunkReaderStatistics = New<TChunkReaderStatistics>();
    ChunkReadOptions_.ReadSessionId = TReadSessionId::Create();
    ChunkReadOptions_.JobIoMeter = Host_->GetJobIoMeter();
}

void TJob::Initialize()
{
    PopulateInputNodeDirectory();
    PopulateChunkReplicaCacheWithHunkChunks();

    const auto& schedulerJobSpecExt = Host_->GetJobSpecHelper()->GetJobSpecExt();
    JobProfiler_ = CreateJobProfiler(&schedulerJobSpecExt);
    JobProfiler_->Start();
}

void TJob::PopulateInputNodeDirectory() const
{
    Host_
        ->GetClient()
        ->GetNativeConnection()
        ->GetNodeDirectory()
        ->MergeFrom(Host_->GetJobSpecHelper()->GetJobSpecExt().input_node_directory());
}

void TJob::PrepareExecution(const IJobProxyEnvironmentPtr& /*environment*/)
{ }

void TJob::PopulateChunkReplicaCacheWithHunkChunks() const
{
    const auto& jobSpecExt = Host_->GetJobSpecHelper()->GetJobSpecExt();
    const auto& dataSourceDirectory = Host_->GetJobSpecHelper()->GetDataSourceDirectory();
    const auto& chunkReaderHost = Host_->GetChunkReaderHost();

    THashMap<TClusterName, IChunkReplicaCachePtr> clusterToChunkReplicaCache;
    auto getChunkReplicaCache = [&] (const TClusterName& clusterName) {
        auto it = clusterToChunkReplicaCache.find(clusterName);
        if (it == clusterToChunkReplicaCache.end()) {
            auto client = chunkReaderHost->CreateHostForCluster(clusterName)->Client;
            it = EmplaceOrCrash(
                clusterToChunkReplicaCache,
                clusterName,
                client->GetNativeConnection()->GetChunkReplicaCache());
        }
        return it->second;
    };

    for (const auto& tableSpec : Concatenate(
        jobSpecExt.input_table_specs(),
        jobSpecExt.foreign_input_table_specs()))
    {
        for (const auto& hunkChunkSpec : tableSpec.hunk_chunk_specs()) {
            auto chunkId = FromProto<TChunkId>(hunkChunkSpec.chunk_id());
            auto replicas = FromProto<TChunkReplicaWithMediumList>(hunkChunkSpec.replicas());
            if (replicas.empty()) {
                continue;
            }

            const auto& dataSource = dataSourceDirectory->DataSources()[hunkChunkSpec.table_index()];
            getChunkReplicaCache(dataSource->GetClusterName())->UpdateReplicas(
                chunkId,
                TAllyReplicasInfo::FromChunkReplicas(replicas));
        }
    }
}

std::vector<NChunkClient::TChunkId> TJob::DumpInputContext(TTransactionId /*transactionId*/)
{
    THROW_ERROR_EXCEPTION(NJobProxy::EErrorCode::UnsupportedJobType,
        "Dumping input context is not supported for built-in jobs");
}

NApi::TGetJobStderrResponse TJob::GetStderr(const NApi::TGetJobStderrOptions& /*options*/)
{
    THROW_ERROR_EXCEPTION(NJobProxy::EErrorCode::UnsupportedJobType,
        "Getting stderr is not supported for built-in jobs");
}

std::optional<std::string> TJob::GetFailContext()
{
    THROW_ERROR_EXCEPTION(NJobProxy::EErrorCode::UnsupportedJobType,
        "Getting stderr is not supported for built-in jobs");
}

std::vector<TJobProfile> TJob::GetProfiles()
{
    if (!JobProfiler_) {
        // Job is not initialized yet.
        return {};
    }

    JobProfiler_->Stop();
    return JobProfiler_->GetProfiles();
}

const TCoreInfos& TJob::GetCoreInfos() const
{
    THROW_ERROR_EXCEPTION(NJobProxy::EErrorCode::UnsupportedJobType,
        "Getting core infos is not supported for built-in jobs");
}

NApi::TPollJobShellResponse TJob::PollJobShell(
    const NJobProberClient::TJobShellDescriptor& /*jobShellDescriptor*/,
    const TYsonString& /*parameters*/)
{
    THROW_ERROR_EXCEPTION(NJobProxy::EErrorCode::UnsupportedJobType,
        "Job shell is not supported for built-in jobs");
}

void TJob::GracefulAbort(TError /*error*/)
{
    THROW_ERROR_EXCEPTION("Graceful abort is not supported for built-in jobs");
}

void TJob::Fail(TError /*error*/)
{
    THROW_ERROR_EXCEPTION("Failing is not supported for built-in jobs");
}

i64 TJob::GetStderrSize() const
{
    return 0;
}

TSharedRef TJob::DumpSensors()
{
    YT_UNIMPLEMENTED();
}

TJobProxyOrchidInfo TJob::GetOrchidInfo()
{
    return TJobProxyOrchidInfo{
        .JobIOInfo = TJobIOOrchidInfo{
            .BufferRowCount = Host_->GetJobSpecHelper()->GetJobIOConfig()->BufferRowCount,
        }
    };
}

std::optional<TJobEnvironmentCpuStatistics> TJob::GetUserJobCpuStatistics() const
{
    return std::nullopt;
}

bool TJob::HasInput() const
{
    return true;
}

bool TJob::HasJobTrace() const
{
    return false;
}

void TJob::FinalizeJobTrace()
{ }

void TJob::OnProgressSaved(TInstant /*when*/)
{
    YT_UNIMPLEMENTED();
}

std::optional<TInstant> TJob::GetLastProgressSaveTime()
{
    return std::nullopt;
}

////////////////////////////////////////////////////////////////////////////////

TSimpleJobBase::TSimpleJobBase(IJobHostPtr host)
    : TJob(host)
    , JobSpec_(host->GetJobSpecHelper()->GetJobSpec())
    , JobSpecExt_(host->GetJobSpecHelper()->GetJobSpecExt())
{
    WriteBlocksOptions_.ClientOptions.JobIoMeter = host->GetJobIoMeter();
}

void TSimpleJobBase::Initialize()
{
    TJob::Initialize();

    // Initialize parallel reader memory manager.
    {
        auto totalReaderMemoryLimit = GetTotalReaderMemoryLimit();
        TParallelReaderMemoryManagerOptions parallelReaderMemoryManagerOptions{
            .TotalReservedMemorySize = totalReaderMemoryLimit,
            .MaxInitialReaderReservedMemory = totalReaderMemoryLimit
        };
        MultiReaderMemoryManager_ = CreateParallelReaderMemoryManager(
            parallelReaderMemoryManagerOptions,
            NChunkClient::TDispatcher::Get()->GetReaderMemoryManagerInvoker());
    }

    if (JobSpecExt_.has_input_query_spec()) {
        const auto inputQuerySpec = FromProto<TInputQuerySpec>(JobSpecExt_.input_query_spec());
        if (inputQuerySpec.CanCreateGranuleFilter()) {
            ChunkReadOptions_.GranuleFilter = CreateGranuleMinMaxFilter(inputQuerySpec.Query, Logger());
        }
    }
}

TJobResult TSimpleJobBase::Run()
{
    YT_TLOG_INFO("Initializing");

    Host_->OnPrepared();

    const auto& jobSpec = Host_->GetJobSpecHelper()->GetJobSpecExt();
    auto enableRowFilter = jobSpec.input_query_spec().options().enable_row_filter();

    IOStartTime_ = GetCpuInstant();
    YT_TLOG_INFO("Started measuring I/O time")
        .With("IOStartTime", CpuInstantToInstant(IOStartTime_));

    if (jobSpec.has_input_query_spec() && enableRowFilter) {
        RunQuery(
            jobSpec.input_query_spec(),
            BIND(&TSimpleJobBase::DoInitializeReader, MakeStrong(this)),
            BIND(&TSimpleJobBase::DoInitializeWriter, MakeStrong(this)),
            GetSandboxRelPath(ESandboxKind::Udf));
    } else {
        InitializeReader();
        InitializeWriter();

        YT_TLOG_INFO("Reading and writing");

        TPipeReaderToWriterOptions options;
        options.BufferRowCount = Host_->GetJobSpecHelper()->GetJobIOConfig()->BufferRowCount;
        options.PipeDelay = Host_->GetJobSpecHelper()->GetJobIOConfig()->Testing->PipeDelay;
        options.ValidateValues = true;
        PipeReaderToWriter(
            CreateApiFromSchemalessChunkReaderAdapter(Reader_),
            Writer_,
            options);
    }

    YT_TLOG_INFO("Finalizing");
    {
        TJobResult result;
        ToProto(result.mutable_error(), TError());

        // ToDo(psushin): return written chunks only if required.
        auto* jobResultExt = result.MutableExtension(TJobResultExt::job_result_ext);
        for (const auto& chunkSpec : Writer_->GetWrittenChunkSpecs()) {
            auto* resultChunkSpec = jobResultExt->add_output_chunk_specs();
            *resultChunkSpec = chunkSpec;
            FilterProtoExtensions(resultChunkSpec->mutable_chunk_meta()->mutable_extensions(), GetSchedulerChunkMetaExtensionTagsFilter());
        }

        if (ShouldSendBoundaryKeys()) {
            *jobResultExt->add_output_boundary_keys() = GetWrittenChunksBoundaryKeys(Writer_);
        }

        return result;
    }
}

void TSimpleJobBase::Cleanup()
{ }

void TSimpleJobBase::PrepareArtifacts()
{ }

bool TSimpleJobBase::ShouldSendBoundaryKeys() const
{
    return true;
}

double TSimpleJobBase::GetProgress() const
{
    if (TotalRowCount_ == 0) {
        YT_TLOG_WARNING("Calculated job progress, total row count is zero");
        return 0;
    } else {
        i64 rowCount = GetReadRowCount();
        double progress = static_cast<double>(rowCount) / TotalRowCount_;
        YT_TLOG_DEBUG("Calculated job progress")
            .With("Progress", progress)
            .With("ReadRowCount", rowCount);
        return progress;
    }
}

std::vector<TChunkId> TSimpleJobBase::GetFailedChunkIds() const
{
    return Reader_ ? Reader_->GetFailedChunkIds() : std::vector<TChunkId>();
}

i64 TSimpleJobBase::GetReadRowCount() const
{
    return Reader_ ? Reader_->GetDataStatistics().row_count() : 0;
}

IJob::TStatistics TSimpleJobBase::GetStatistics() const
{
    TStatistics result;

    if (Reader_) {
        result.TotalInputStatistics = {
            .DataStatistics = {Reader_->GetDataStatistics()},
            .CodecStatistics = Reader_->GetDecompressionStatistics(),
        };

        result.TimingStatistics = Reader_->GetTimingStatistics();

        result.LatencyStatistics.InputTimeToFirstReadBatch = Reader_->GetTimeToFirstBatch();
    }

    if (Writer_) {
        result.ChunkWriterStatistics = {WriteBlocksOptions_.ClientOptions.ChunkWriterStatistics};

        result.OutputStatistics = {{
            .DataStatistics = {Writer_->GetDataStatistics()},
            .CodecStatistics = {Writer_->GetCompressionStatistics()},
        }};

        // XXX(coteeq): I think that semantically this is the right field
        // to dump this statistic into, but it feels weird that we just
        // skipped |InputTimeToFirstWrittenBatch| entirely :/.
        result.LatencyStatistics.OutputTimeToFirstReadBatch.push_back(
            Writer_->GetTimeToFirstBatch());

        result.WriterTimingStatistics.push_back(
            Writer_->GetTimingStatistics());
    }

    return result;
}

TTableWriterConfigPtr TSimpleJobBase::GetWriterConfig(const TTableOutputSpec& outputSpec)
{
    auto ioConfig = Host_->GetJobSpecHelper()->GetJobIOConfig();
    auto config = outputSpec.dynamic()
        ? ioConfig->DynamicTableWriter
        : ioConfig->TableWriter;
    if (outputSpec.has_table_writer_config()) {
        config = UpdateYsonStruct(
            config,
            ConvertTo<INodePtr>(TYsonString(outputSpec.table_writer_config())));
    }
    return config;
}

TInterruptDescriptor TSimpleJobBase::GetInterruptDescriptor() const
{
    if (Interrupted_) {
        YT_VERIFY(Reader_);
        return Reader_->GetInterruptDescriptor(NYT::TRange<TUnversionedRow>());
    } else {
        return {};
    }
}

void TSimpleJobBase::Interrupt()
{
    if (!Host_->GetJobSpecHelper()->IsReaderInterruptionSupported()) {
        THROW_ERROR_EXCEPTION("Interrupting is not supported for this type of jobs")
            .With("job_type", Host_->GetJobSpecHelper()->GetJobType());
    }

    if (!Initialized_) {
        THROW_ERROR_EXCEPTION(NJobProxy::EErrorCode::InterruptionFailed, "Cannot interrupt uninitialized reader");
    }

    if (!Interrupted_) {
        YT_VERIFY(Reader_);
        Interrupted_ = true;

        if (Reader_->GetDataStatistics().row_count() > 0) {
            Reader_->Interrupt();
        } else {
            THROW_ERROR_EXCEPTION(NJobProxy::EErrorCode::InterruptionFailed, "Cannot interrupt reader that didn't start reading");
        }
    }
}

ISchemalessMultiChunkReaderPtr TSimpleJobBase::DoInitializeReader(
    TNameTablePtr nameTable,
    const TColumnFilter& columnFilter)
{
    YT_VERIFY(!Reader_);
    YT_VERIFY(!Initialized_.load());

    Reader_ = CreateProfilingMultiChunkReader(ReaderFactory_(nameTable, columnFilter), IOStartTime_);
    Initialized_ = true;

    YT_TLOG_INFO("Reader initialized");

    return Reader_;
}

ISchemalessMultiChunkWriterPtr TSimpleJobBase::DoInitializeWriter(
    TNameTablePtr nameTable,
    TTableSchemaPtr schema)
{
    YT_VERIFY(!Writer_);

    Writer_ = CreateProfilingMultiChunkWriter(WriterFactory_(nameTable, schema), IOStartTime_);

    YT_TLOG_INFO("Writer initialized");

    return Writer_;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NJobProxy
