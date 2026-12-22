#include "user_job.h"

#include "asan_warning_filter.h"
#include "core_watcher.h"
#include "environment.h"
#include "job_detail.h"
#include "memory_tracker.h"
#include "private.h"
#include "stderr_writer.h"
#include "tmpfs_manager.h"
#include "trace_consumer.h"
#include "trace_event_processor.h"
#include "user_job_synchronizer_service.h"
#include "user_job_write_controller.h"

#ifdef __linux__
#include <yt/yt/library/containers/instance.h>
#include <yt/yt/library/containers/porto_executor.h>
#endif

#include <yt/yt/server/job_proxy/public.h>

#include <yt/yt/server/lib/exec_node/config.h>
#include <yt/yt/server/lib/exec_node/helpers.h>
#include <yt/yt/server/lib/exec_node/supervisor_service_proxy.h>

#include <yt/yt/server/lib/job_proxy/config.h>
#include <yt/yt/server/lib/job_proxy/job_probe.h>

#include <yt/yt/server/lib/misc/public.h>

#include <yt/yt/server/lib/shell/shell_manager.h>

#include <yt/yt/server/exec/user_job_synchronizer.h>

#include <yt/yt/server/lib/user_job/config.h>

#include <yt/yt/server/tools/proc.h>
#include <yt/yt/server/tools/signaler.h>
#include <yt/yt/server/tools/tools.h>

#include <yt/yt/ytlib/chunk_client/chunk_reader_statistics.h>
#include <yt/yt/ytlib/chunk_client/helpers.h>

#include <yt/yt/ytlib/controller_agent/public.h>

#include <yt/yt/ytlib/controller_agent/proto/job.pb.h>

#include <yt/yt/ytlib/file_client/file_chunk_output.h>

#include <yt/yt/ytlib/job_proxy/helpers.h>
#include <yt/yt/ytlib/job_proxy/profiling_writer.h>
#include <yt/yt/ytlib/job_proxy/user_job_read_controller.h>

#include <yt/yt/ytlib/query_client/functions_cache.h>

#include <yt/yt/ytlib/scheduler/helpers.h>

#include <yt/yt/ytlib/table_client/config.h>
#include <yt/yt/ytlib/table_client/helpers.h>
#include <yt/yt/ytlib/table_client/schemaful_reader_adapter.h>
#include <yt/yt/ytlib/table_client/schemaless_chunk_writer.h>
#include <yt/yt/ytlib/table_client/schemaless_multi_chunk_reader.h>

#include <yt/yt/ytlib/transaction_client/public.h>

#include <yt/yt/library/process/process.h>
#include <yt/yt/library/process/subprocess.h>

#include <yt/yt/library/query/engine_api/evaluator.h>

#include <yt/yt/library/query/base/public.h>
#include <yt/yt/library/query/base/query.h>

#include <yt/yt/client/formats/parser.h>

#include <yt/yt/client/query_client/query_statistics.h>

#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/table_consumer.h>
#include <yt/yt/client/table_client/unversioned_writer.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/finally.h>
#include <yt/yt/core/misc/fs.h>
#include <yt/yt/core/misc/pattern_formatter.h>
#include <yt/yt/core/misc/statistics.h>

#include <yt/yt/core/net/connection.h>

#include <yt/yt/core/rpc/server.h>

#include <yt/yt/core/ypath/tokenizer.h>

#include <library/cpp/yt/containers/ordered_hash_map.h>

#include <library/cpp/yt/cpu_clock/clock.h>

#include <library/cpp/yt/error/error_helpers.h>

#include <library/cpp/yt/system/env.h>
#include <library/cpp/yt/system/handle_eintr.h>

#include <library/cpp/yt/misc/numeric_helpers.h>

#include <util/generic/guid.h>

#include <util/stream/null.h>
#include <util/stream/tee.h>

#include <util/system/compiler.h>
#include <util/system/execpath.h>
#include <util/system/fs.h>
#include <util/system/shellcommand.h>

#include <algorithm>

namespace NYT::NJobProxy {

using namespace NApi;
using namespace NTools;
using namespace NYTree;
using namespace NYson;
using namespace NNet;
using namespace NTableClient;
using namespace NFormats;
using namespace NFS;
using namespace NProfiling;
using namespace NControllerAgent;
using namespace NControllerAgent::NProto;
using namespace NShell;
using namespace NTransactionClient;
using namespace NConcurrency;
using namespace NJobAgent;
using namespace NChunkClient;
using namespace NFileClient;
using namespace NChunkClient::NProto;
using namespace NPipeIO;
using namespace NQueryClient;
using namespace NRpc;
using namespace NCoreDump;
using namespace NExecNode;
using namespace NYPath;
using namespace NJobProberClient;
using namespace NJobTrackerClient;
using namespace NUserJob;
using namespace NStatisticPath;
using namespace NServer;

using NControllerAgent::NProto::TJobResult;
using NControllerAgent::NProto::TJobSpec;
using NControllerAgent::NProto::TUserJobSpec;
using NControllerAgent::NProto::TCoreInfo;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

#ifdef _unix_

constexpr int JobStatisticsFD = 5;
constexpr int JobProfileFD = 8;
constexpr size_t BufferSize = 1_MB;

constexpr size_t MaxCustomStatisticsPathLength = 512;

constexpr int DefaultArtifactPermissions = 0666;
constexpr int ExecutableArtifactPermissions = 0777;

static TNullOutput NullOutput;

////////////////////////////////////////////////////////////////////////////////

static std::optional<int> GetUserJobUserId(
    const TJobProxyInternalConfigPtr& config,
    const TUserJobSpec& userJobSpec,
    EJobEnvironmentType jobEnvironmentType)
{
    if (config->DoNotSetUserId || jobEnvironmentType != EJobEnvironmentType::Porto) {
        return std::nullopt;
    }

    auto userId = userJobSpec.enable_fixed_user_id()
        ? config->JobEnvironment->StartUid
        : config->JobEnvironment->StartUid + config->SlotIndex;
    YT_VERIFY(userId > 0);
    return userId;
}

////////////////////////////////////////////////////////////////////////////////

static std::string CreateNamedPipePath()
{
    std::string name = CreateGuidAsString();
    return GetRealPath(CombinePaths("./pipes", name));
}

static TNamedPipePtr CreateNamedPipe()
{
    auto path = CreateNamedPipePath();
    return TNamedPipe::Create(path, DefaultArtifactPermissions);
}

////////////////////////////////////////////////////////////////////////////////

class TUserJob
    : public TJob
{
public:
    TUserJob(
        IJobHostPtr host,
        const TUserJobSpec& userJobSpec,
        TJobId jobId,
        EJobType jobType,
        const std::vector<int>& ports,
        std::unique_ptr<TUserJobWriteController> userJobWriteController)
        : TJob(host)
        , Logger(Host_->GetLogger())
        , JobId_(jobId)
        , JobType_(jobType)
        , UserJobWriteController_(std::move(userJobWriteController))
        , UserJobSpec_(userJobSpec)
        , Config_(Host_->GetConfig())
        , JobIOConfig_(Host_->GetJobSpecHelper()->GetJobIOConfig())
        , JobEnvironmentType_(Config_->JobEnvironment.GetType())
        , UserId_(GetUserJobUserId(Config_, UserJobSpec_, JobEnvironmentType_))
        , UserJobEnvironment_(Host_->CreateUserJobEnvironment(
            TJobSpecEnvironmentOptions{
                .EnablePortoMemoryTracking = UserJobSpec_.use_porto_memory_tracking(),
                .EnableCoreDumps = UserJobSpec_.has_core_table_spec(),
                .EnableGpuCoreDumps = UserJobSpec_.enable_cuda_gpu_core_dump(),
                .EnablePorto = TranslateEnablePorto(FromProto<NScheduler::EEnablePorto>(UserJobSpec_.enable_porto())),
                .TargetUserId = UserId_,
                .ThreadLimit = UserJobSpec_.thread_limit()
            }))
        , Ports_(ports)
        , JobErrorPromise_(NewPromise<void>())
        , PipeIOPool_(CreateThreadPool(JobIOConfig_->PipeIOPoolSize, "PipeIO"))
        , AuxQueue_(New<TActionQueue>("JobAux"))
        , ReadStderrInvoker_(CreateSerializedInvoker(PipeIOPool_->GetInvoker(), "user_job"))
        , TmpfsManager_(New<TTmpfsManager>(Config_->TmpfsManager))
        , MemoryTracker_(New<TMemoryTracker>(
            Config_->MemoryTracker,
            UserJobEnvironment_,
            TmpfsManager_,
            UserJobSpec_.enable_adaptive_tmpfs_memory_reserve()))
        , TraceEventProcessor_(New<TJobTraceEventProcessor>(
            Config_->JobTraceEventProcessor,
            Host_->GetClient()->GetNativeConnection(),
            Host_->GetOperationId(),
            jobId,
            Config_->OperationsArchiveVersion))
        , TraceConsumer_(TraceEventProcessor_)
        , TraceEventOutput_(std::make_unique<NTableClient::TTableOutput>(CreateParserForFormat(
            TFormat(EFormatType::Json),
            EDataType::Tabular,
            &TraceConsumer_)))
    {
        Host_->GetRpcServer()->RegisterService(CreateUserJobSynchronizerService(Logger, ExecutorPreparedPromise_, AuxQueue_->GetInvoker()));

        InputPipeBlinker_ = New<TPeriodicExecutor>(
            AuxQueue_->GetInvoker(),
            BIND(&TUserJob::BlinkInputPipe, MakeWeak(this)),
            Config_->InputPipeBlinkerPeriod);

        MemoryWatchdogExecutor_ = New<TPeriodicExecutor>(
            AuxQueue_->GetInvoker(),
            BIND(&TUserJob::CheckMemoryUsage, MakeWeak(this)),
            Config_->JobEnvironment->MemoryWatchdogPeriod);

        ThrashingDetector_ = New<TPeriodicExecutor>(
            AuxQueue_->GetInvoker(),
            BIND(&TUserJob::CheckThrashing, MakeWeak(this)),
            Config_->JobEnvironment->JobThrashingDetector->CheckPeriod);

        if (!Config_->BusServer->UnixDomainSocketPath) {
            THROW_ERROR_EXCEPTION("Unix domain socket path is not configured");
        }

        BlockIOWatchdogExecutor_ = New<TPeriodicExecutor>(
            AuxQueue_->GetInvoker(),
            BIND(&TUserJob::CheckBlockIOUsage, MakeWeak(this)),
            UserJobEnvironment_->GetBlockIOWatchdogPeriod());

        if (UserJobSpec_.has_core_table_spec()) {
            const auto& coreTableSpec = UserJobSpec_.core_table_spec();

            auto tableWriterOptions = ConvertTo<TTableWriterOptionsPtr>(
                TYsonString(coreTableSpec.output_table_spec().table_writer_options()));
            tableWriterOptions->EnableValidationOptions();
            auto schemaId = FromProto<TMasterTableSchemaId>(coreTableSpec.output_table_spec().schema_id());
            auto chunkList = FromProto<TChunkListId>(coreTableSpec.output_table_spec().chunk_list_id());
            auto blobTableWriterConfig = ConvertTo<TBlobTableWriterConfigPtr>(TYsonString(coreTableSpec.blob_table_writer_config()));
            auto debugTransactionId = FromProto<TTransactionId>(UserJobSpec_.debug_transaction_id());

            CoreWatcher_ = New<TCoreWatcher>(
                Config_->CoreWatcher,
                GetRealPath("./cores"),
                Host_,
                AuxQueue_->GetInvoker(),
                blobTableWriterConfig,
                tableWriterOptions,
                debugTransactionId,
                chunkList,
                schemaId);
        }
    }

    void Initialize() override
    {
        TJob::Initialize();

        IOStartTime_ = GetCpuInstant();
        YT_TLOG_INFO("Started measuring I/O time")
            .With("IOStartTime", CpuInstantToInstant(IOStartTime_));

        UserJobReadController_ = CreateUserJobReadController(
            Host_->GetJobSpecHelper(),
            Host_->GetChunkReaderHost(),
            PipeIOPool_->GetInvoker(),
            BIND(&IJobHost::ReleaseNetwork, MakeWeak(Host_)),
            GetSandboxRelPath(ESandboxKind::Udf),
            ChunkReadOptions_,
            Host_->GetLocalHostName(),
            Config_->PipeReaderTimeoutThreshold,
            Config_->AdaptiveRowCountUpperBound);
    }

    void PrepareExecution(const IJobProxyEnvironmentPtr& environment) override
    {
        for (const auto& [name, proto] : UserJobSpec_.sidecars()) {
            auto& sidecar = Sidecars_[name];
            sidecar.Spec = New<NScheduler::TSidecarJobSpec>();
            FromProto(sidecar.Spec.Get(), proto);
            for (const auto& [key, value] : proto.environment()) {
                sidecar.Environment.emplace(key, value);
            }
        }

        UserJobWriteController_->Init(IOStartTime_);
        PreparePipes();
        PrepareEnvironment();

        if (!Sidecars_.empty()) {
            environment->StartSidecars(Sidecars_);
        }

        PrepareExecutorConfig();
    }

    TJobResult Run() override
    {
        YT_TLOG_INFO("Starting job process");

        bool expected = false;
        if (!JobErrorPromise_.IsSet() && Prepared_.compare_exchange_strong(expected, true)) {
            ProcessFinished_ = SpawnUserProcess();
            YT_TLOG_INFO("Job process started");

            InitShellManager();

            if (BlockIOWatchdogExecutor_) {
                BlockIOWatchdogExecutor_->Start();
            }

            TDelayedExecutorCookie timeLimitCookie;
            if (UserJobSpec_.has_job_time_limit()) {
                auto timeLimit = FromProto<TDuration>(UserJobSpec_.job_time_limit());
                YT_TLOG_INFO("Setting job time limit")
                    .With("Limit", timeLimit);
                timeLimitCookie = TDelayedExecutor::Submit(
                    BIND(&TUserJob::OnJobTimeLimitExceeded, MakeWeak(this))
                        .Via(AuxQueue_->GetInvoker()),
                    timeLimit);
            }

            DoJobIO();

            TDelayedExecutor::Cancel(timeLimitCookie);
            WaitFor(InputPipeBlinker_->Stop())
                .ThrowOnError();

            if (!JobErrorPromise_.IsSet()) {
                FinalizeJobIO();
            }

            if (UserJobEnvironment_) {
                UserJobEnvironment_->FinalizeStatistics();
            }

            CleanupUserProcesses();

            if (BlockIOWatchdogExecutor_) {
                WaitFor(BlockIOWatchdogExecutor_->Stop())
                    .ThrowOnError();
            }
            WaitFor(MemoryWatchdogExecutor_->Stop())
                .ThrowOnError();
            WaitFor(ThrashingDetector_->Stop())
                .ThrowOnError();
        } else {
            JobErrorPromise_.TrySet(TError("Job aborted"));
            if (ShouldAccountTmpfsDuringPreparation()) {
                WaitFor(MemoryWatchdogExecutor_->Stop())
                    .ThrowOnError();
            }
        }

        auto jobResultError = JobErrorPromise_.TryGet();

        std::vector<TError> innerErrors;

        if (jobResultError) {
            innerErrors.push_back(*jobResultError);
        }

        TJobResult result;
        auto* jobResultExt = result.MutableExtension(TJobResultExt::job_result_ext);
        jobResultExt->set_has_stderr(ErrorOutput_->GetCurrentSize() > 0);
        UserJobWriteController_->PopulateStderrResult(jobResultExt);

        if (jobResultError) {
            try {
                DumpFailContexts(jobResultExt);
            } catch (const std::exception& ex) {
                YT_TLOG_ERROR("Failed to dump input context")
                    .With(ex);
            }
        } else {
            UserJobWriteController_->PopulateResult(jobResultExt);
        }

        if (UserJobSpec_.has_core_table_spec()) {
            auto coreDumped = jobResultError && jobResultError->Attributes().Get("core_dumped", false /*defaultValue*/);
            std::optional<TDuration> finalizationTimeout;
            if (coreDumped) {
                finalizationTimeout = Config_->CoreWatcher->FinalizationTimeout;
                YT_TLOG_INFO("Job seems to produce core dump, core watcher will wait for it")
                    .With("FinalizationTimeout", finalizationTimeout);
            }
            auto coreResult = CoreWatcher_->Finalize(finalizationTimeout);

            YT_TLOG_INFO("Core watcher finalized")
                .With("CoreDumpCount", coreResult.CoreInfos.size());

            if (!coreResult.CoreInfos.empty()) {
                for (const auto& coreInfo : coreResult.CoreInfos) {
                    YT_TLOG_INFO("Core file found")
                        .With("Pid", coreInfo.process_id())
                        .With("ExecutableName", coreInfo.executable_name())
                        .With("Size", coreInfo.size());
                }
                if (UserJobSpec_.fail_job_on_core_dump()) {
                    innerErrors.push_back(TError(NJobProxy::EErrorCode::UserJobProducedCoreFiles, "User job produced core files")
                        .With("core_infos", coreResult.CoreInfos));
                }
            }

            CoreInfos_ = coreResult.CoreInfos;

            ToProto(jobResultExt->mutable_core_infos(), coreResult.CoreInfos);
            YT_VERIFY(coreResult.BoundaryKeys.empty() || coreResult.BoundaryKeys.sorted());
            ToProto(jobResultExt->mutable_core_result(), coreResult.BoundaryKeys);
        }

        if (ShellManager_) {
            WaitFor(BIND(&IShellManager::GracefulShutdown, ShellManager_, TError("Job completed"))
                .AsyncVia(Host_->GetControlInvoker())
                .Run())
                .ThrowOnError();
        }

        if (Config_->CheckUserJobOomKill) {
            // Detect OOM kills in job environment regardless of exit status of the main process.
            if (auto oomKillCount = UserJobEnvironment_->GetJobOomKillCount(); oomKillCount.value_or(0)) {
                YT_TLOG_INFO("Out of memory kill detected")
                    .With("OomKillCount", *oomKillCount);
                auto error = TError(
                    EErrorCode::MemoryLimitExceeded,
                    "User job process killed by OOM")
                    .With("oom_kill_count", *oomKillCount)
                    .With("abort_reason", EAbortReason::ResourceOverdraft);
                innerErrors.push_back(std::move(error));
            }
        }

        auto jobError = innerErrors.empty()
            ? TError()
            : TError(NJobProxy::EErrorCode::UserJobFailed, "User job failed").With(std::move(innerErrors));

        ToProto(result.mutable_error(), jobError);
        // TODO(arkady-e1ppa): Consider leaving the field empty if exit code is not set.
        result.set_exit_code(FindAttributeRecursive<int>(jobError, "exit_code").value_or(0));

        return result;
    }

    void Cleanup() override
    {
        if (Prepared_.exchange(false)) {
            // Job has been prepared.
            CleanupUserProcesses();
        }
    }

    void PrepareArtifacts() override
    {
        YT_TLOG_INFO("Started preparing artifacts");

        if (ShouldAccountTmpfsDuringPreparation()) {
            // Artifact copies can grow tmpfs before the user process exists.
            MemoryWatchdogExecutor_->Start();
        }

        // Prepare user artifacts.
        for (const auto& file : UserJobSpec_.files()) {
            if (JobErrorPromise_.IsSet()) {
                break;
            }

            if (!file.bypass_artifact_cache() && !file.copy_file()) {
                continue;
            }

            PrepareArtifact(
                file.file_name(),
                file.executable() ? ExecutableArtifactPermissions : DefaultArtifactPermissions);
        }

        if (ShouldAccountTmpfsDuringPreparation()) {
            // Sample end-of-preparation tmpfs usage so fast copies cannot miss
            // the peak or evade memory checks before user code runs.
            auto executedEvent = MemoryWatchdogExecutor_->GetExecutedEvent();
            MemoryWatchdogExecutor_->ScheduleOutOfBand();
            WaitFor(executedEvent)
                .ThrowOnError();
        }

        // We need to give read access to sandbox directory to yt_node/yt_job_proxy effective user (usually yt:yt)
        // and to job user (e.g. yt_slot_N). Since they can have different groups, we fallback to giving read
        // access to everyone.
        // job proxy requires read access e.g. for getting tmpfs size.
        // Write access is for job user only, who becomes an owner.
        if (UserId_ && !JobErrorPromise_.IsSet()) {
            auto sandboxPath = CombinePaths(
                Host_->GetPreparationPath(),
                GetSandboxRelPath(ESandboxKind::User));

            auto config = New<TChownChmodConfig>();
            config->Permissions = 0755;
            config->Path = sandboxPath;
            config->UserId = static_cast<uid_t>(*UserId_);
            RunTool<TChownChmodTool>(config);
        }

        YT_TLOG_INFO("Artifacts prepared");
    }

    void PrepareArtifact(
        const std::string& artifactName,
        int permissions)
    {
        auto Logger = this->Logger
            .WithTag("ArtifactName", artifactName);

        YT_TLOG_INFO("Preparing artifact");

        std::string sandboxPath;
        if (UserJobEnvironment_->HasRootFS()) {
            YT_VERIFY(Config_->RootPath);
            sandboxPath = CombinePaths(
                *Config_->RootPath,
                Format("slot/%v", GetSandboxRelPath(ESandboxKind::User)));
        } else {
            sandboxPath = CombinePaths(
                Host_->GetPreparationPath(),
                GetSandboxRelPath(ESandboxKind::User));
        }

        YT_VERIFY(NFS::Exists(sandboxPath));
        auto artifactPath = CombinePaths(sandboxPath, artifactName);

        YT_TLOG_INFO("Copy artifact")
            .With("ArtifactPath", artifactPath);

        auto onError = [&] (const TError& error) {
            Host_->OnArtifactPreparationFailed(artifactName, artifactPath, error);
        };

        try {
            auto pipePath = CreateNamedPipePath();
            auto pipe = TNamedPipe::Create(pipePath, /*permissions*/ 0755);

            auto pipeFd = HandleEintr(::open, pipePath.c_str(), O_RDONLY | O_NONBLOCK);
            TFile pipeFile(pipeFd);

            MakeDirRecursive(GetDirectoryName(artifactPath));

            TFile artifactFile(artifactPath, CreateAlways | WrOnly | Seq | CloseOnExec);
            artifactFile.Flock(LOCK_EX);

            Host_->PrepareArtifact(artifactName, pipePath);

            // Now pipe is opened and O_NONBLOCK is not required anymore.
            auto fcntlResult = HandleEintr(::fcntl, pipeFd, F_SETFL, O_RDONLY);
            if (fcntlResult < 0) {
                THROW_ERROR_EXCEPTION("Failed to disable O_RDONLY for artifact pipe")
                    .With(TError::FromSystem());
            }

            YT_TLOG_INFO("Materializing artifact");

            if (Config_->TestingConfig->HaltWhenMaterializingArtifact) {
                Sleep(TDuration::Max());
            }

            constexpr ssize_t SpliceCopyBlockSize = 16_MB;
            Splice(pipeFile, artifactFile, SpliceCopyBlockSize);

            SetPermissions(artifactPath, permissions);

            YT_TLOG_INFO("Artifact materialized with permissions")
                .WithFormat("Permissions", "%x", permissions);
        } catch (const TSystemError& ex) {
            // For util functions.
            onError(TError::FromSystem(ex));
        } catch (const std::exception& ex) {
            onError(TError(ex));
        }
    }

    double GetProgress() const override
    {
        return UserJobReadController_->GetProgress();
    }

    i64 GetStderrSize() const override
    {
        if (!Prepared_) {
            return 0;
        }
        auto result = WaitFor(BIND([this, this_ = MakeStrong(this)] { return ErrorOutput_->GetCurrentSize(); })
            .AsyncVia(ReadStderrInvoker_)
            .Run());
        THROW_ERROR_EXCEPTION_IF_FAILED(result, "Error collecting job stderr size");
        return result.Value();
    }

    std::vector<TChunkId> GetFailedChunkIds() const override
    {
        return UserJobReadController_->GetFailedChunkIds();
    }

    TInterruptDescriptor GetInterruptDescriptor() const override
    {
        return UserJobReadController_->GetInterruptDescriptor();
    }

    i64 GetReadRowCount() const override
    {
        if (!HasInput()) {
            return 0;
        }

        auto dataStatistics = UserJobReadController_->GetDataStatistics();
        return dataStatistics ? dataStatistics->row_count() : 0;
    }

private:
    const NLogging::TLogger Logger;

    const TJobId JobId_;
    const EJobType JobType_;

    const std::unique_ptr<TUserJobWriteController> UserJobWriteController_;
    IUserJobReadControllerPtr UserJobReadController_;

    const TUserJobSpec& UserJobSpec_;

    const TJobProxyInternalConfigPtr Config_;
    const NScheduler::TJobIOConfigPtr JobIOConfig_;
    const EJobEnvironmentType JobEnvironmentType_;
    const std::optional<int> UserId_;
    const IUserJobEnvironmentPtr UserJobEnvironment_;

    std::vector<int> Ports_;

    TPromise<void> JobErrorPromise_;

    const IThreadPoolPtr PipeIOPool_;
    const TActionQueuePtr AuxQueue_;
    const IInvokerPtr ReadStderrInvoker_;

    std::string InputPipePath_;

    std::atomic<bool> Prepared_ = false;
    std::atomic<bool> Woodpecker_ = false;
    std::atomic<bool> JobStarted_ = false;
    std::atomic<bool> InterruptionSignalSent_ = false;

    const TTmpfsManagerPtr TmpfsManager_;

    const TMemoryTrackerPtr MemoryTracker_;

    std::vector<std::unique_ptr<IOutputStream>> TableOutputs_;

    // Writes stderr data to Cypress file.
    std::unique_ptr<TStderrWriter> ErrorOutput_;

    // Core infos.
    TCoreInfos CoreInfos_;

    // StderrCombined_ is set only if stderr table is specified.
    // It redirects data to both ErrorOutput_ and stderr table writer.
    std::unique_ptr<TTeeOutput> StderrCombined_;

    IShellManagerPtr ShellManager_;

    std::vector<TNamedPipeConfigPtr> PipeConfigs_;

#ifdef _asan_enabled_
    std::unique_ptr<TAsanWarningFilter> AsanWarningFilter_;
#endif

    std::unique_ptr<TTableOutput> StatisticsOutput_;
    std::unique_ptr<IYsonConsumer> StatisticsConsumer_;

    std::vector<IConnectionReaderPtr> TablePipeReaders_;
    std::vector<IConnectionWriterPtr> TablePipeWriters_;
    IConnectionReaderPtr StatisticsPipeReader_;
    IConnectionReaderPtr StderrPipeReader_;
    IConnectionReaderPtr ProfilePipeReader_;

    const TJobTraceEventProcessorPtr TraceEventProcessor_;
    TTraceConsumer TraceConsumer_;
    std::unique_ptr<TTableOutput> TraceEventOutput_;

    std::vector<ISchemalessFormatWriterPtr> FormatWriters_;

    // Actually InputActions_ has only one element,
    // but use vector to reuse runAction code
    std::vector<TCallback<void()>> InputActions_;
    std::vector<TCallback<void()>> OutputActions_;
    std::vector<TCallback<void()>> StderrActions_;
    std::vector<TCallback<void()>> FinalizeActions_;

    TFuture<void> ProcessFinished_;
    TOrderedHashMap<std::string, std::string> EnvironmentPairsByName_;
    THashMap<std::string, TSidecarStartInfo> Sidecars_;

    std::optional<TExecutorInfo> ExecutorInfo_;

    std::atomic<std::optional<TDuration>> UserContainerFinalizationTime_;

    TPeriodicExecutorPtr MemoryWatchdogExecutor_;
    TPeriodicExecutorPtr BlockIOWatchdogExecutor_;
    TPeriodicExecutorPtr InputPipeBlinker_;
    TPeriodicExecutorPtr ThrashingDetector_;

    TPromise<TExecutorInfo> ExecutorPreparedPromise_ = NewPromise<TExecutorInfo>();

    YT_DECLARE_SPIN_LOCK(TSpinLock, StatisticsLock_);
    NYT::TStatistics CustomStatistics_;

    std::atomic<int> JobProfilerFailureCount_ = 0;

    TCoreWatcherPtr CoreWatcher_;

    std::optional<std::string> FailContext_;

    std::atomic<bool> NotFullyConsumed_ = false;

    i64 LastMajorPageFaultCount_ = 0;
    i64 PageFaultLimitOverflowCount_ = 0;

    std::atomic<TInstant> LastProgressSaveTime_ = TInstant::Zero();

    THashMap<pid_t, int> OomScoreAdjs_;

    TFuture<void> SpawnUserProcess()
    {
        WaitFor(Host_->GetUserJobContainerCreationThrottler()->Throttle(1))
            .ThrowOnError();

        auto processFinished = UserJobEnvironment_->SpawnUserProcess(
            ExecProgramName,
            {"--config", Host_->AdjustPath(GetExecutorConfigPath())},
            CombinePaths(Host_->GetSlotPath(), GetSandboxRelPath(ESandboxKind::User)));

        // Cleanup requested before this point could have missed the process.
        if (JobErrorPromise_.IsSet()) {
            CleanupUserProcesses();
        }

        return processFinished;
    }

    void InitShellManager()
    {
#ifdef _linux_
        std::vector<std::string> shellEnvironment;
        shellEnvironment.reserve(EnvironmentPairsByName_.size());
        std::vector<std::string> visibleEnvironment;
        visibleEnvironment.reserve(EnvironmentPairsByName_.size());

        for (const auto& [_, variable] : EnvironmentPairsByName_) {
            if (variable.starts_with(NControllerAgent::SecureVaultEnvPrefix) &&
                !UserJobSpec_.enable_secure_vault_variables_in_job_shell())
            {
                continue;
            }
            if (JobEnvironmentType_ == EJobEnvironmentType::Cri
                ? !variable.starts_with("YT_") || !Host_->GetJobSpecHelper()->GetJobSpecExt().ignore_yt_variables_in_shell_environment()
                // TODO(ignat, faucct): investigate why $HOME breaks shell start in porto tests
                // https://github.com/ytsaurus/ytsaurus/pull/1041#issuecomment-2608440987
                : variable.starts_with("YT_") && !Host_->GetJobSpecHelper()->GetJobSpecExt().ignore_yt_variables_in_shell_environment())
            {
                shellEnvironment.push_back(variable);
            }
            visibleEnvironment.push_back(variable);
        }

        auto shellManagerUid = UserId_;
        if (Config_->TestPollJobShell) {
            shellManagerUid = std::nullopt;
            shellEnvironment.push_back("PS1=\"test_job@shell:\\W$ \"");
        }

        // ToDo(psushin): move ShellManager into user job environment.
        TShellManagerConfig config{
            .PreparationDir = Host_->GetPreparationPath(),
            .WorkingDir = Host_->GetSlotPath(),
            .UserId = shellManagerUid,
            .MessageOfTheDay = Format("Job environment:\n%v\n", JoinToString(visibleEnvironment, TStringBuf("\n"))),
            .Environment = std::move(shellEnvironment),
            .EnableJobShellSeccopm = Config_->EnableJobShellSeccopm,
        };

        switch (JobEnvironmentType_) {
            case EJobEnvironmentType::Testing:
            case EJobEnvironmentType::Simple:
            case EJobEnvironmentType::Cri: {
                ShellManager_ = CreateShellManager(std::move(config));
                break;
            }

            case EJobEnvironmentType::Porto: {
                // YT-13790.
                if (Config_->RootPath) {
                    config.GroupId = 1001;
                }

                auto portoJobEnvironmentConfig = ConvertTo<TPortoJobEnvironmentConfigPtr>(Config_->JobEnvironment);
                auto portoExecutor = NContainers::CreatePortoExecutor(portoJobEnvironmentConfig->PortoExecutor, "job-shell");

                ShellManager_ = CreatePortoShellManager(
                    config,
                    portoExecutor,
                    UserJobEnvironment_->GetUserJobInstance());
                break;
            }

            default:
                YT_ABORT();
        }
#endif
    }

    void CleanupUserProcesses() const
    {
        BIND(&TUserJob::DoCleanupUserProcesses, MakeWeak(this))
            .Via(PipeIOPool_->GetInvoker())
            .Run();
    }

    void DoCleanupUserProcesses() const
    {
        if (UserJobEnvironment_) {
            UserJobEnvironment_->CleanProcesses();
        }
    }

    IOutputStream* CreateStatisticsOutput()
    {
        StatisticsConsumer_.reset(new TStatisticsConsumer(
            BIND(&TUserJob::AddCustomStatistics, Unretained(this))));
        auto parser = CreateParserForFormat(
            TFormat(EFormatType::Yson),
            EDataType::Tabular,
            StatisticsConsumer_.get());
        StatisticsOutput_.reset(new TTableOutput(std::move(parser)));
        return StatisticsOutput_.get();
    }

    TMultiChunkWriterOptionsPtr CreateFileOptions()
    {
        auto options = New<TMultiChunkWriterOptions>();
        options->Account = UserJobSpec_.has_debug_artifacts_account()
            ? UserJobSpec_.debug_artifacts_account()
            : NSecurityClient::TmpAccountName;
        options->ReplicationFactor = 1;
        options->ChunksVital = false;
        return options;
    }

    IOutputStream* CreateErrorOutput()
    {
        IOutputStream* result;

        ErrorOutput_.reset(new TStderrWriter(
            UserJobSpec_.max_stderr_size()));

        auto* stderrTableWriter = UserJobWriteController_->GetStderrTableWriter();
        if (stderrTableWriter) {
            StderrCombined_.reset(new TTeeOutput(ErrorOutput_.get(), stderrTableWriter));
            result = StderrCombined_.get();
        } else {
            result = ErrorOutput_.get();
        }

#ifdef _asan_enabled_
        AsanWarningFilter_.reset(new TAsanWarningFilter(result));
        result = AsanWarningFilter_.get();
#endif

        return result;
    }

    void DumpFailContexts(TJobResultExt* jobResultExt)
    {
        auto contexts = WaitFor(UserJobReadController_->GetInputContext())
            .ValueOrThrow();

        size_t size = 0;
        for (const auto& context : contexts) {
            size += context.Size();
        }

        FailContext_ = std::string();
        FailContext_->reserve(size);
        for (const auto& context : contexts) {
            FailContext_->append(context.Begin(), context.Size());
        }

        jobResultExt->set_has_fail_context(size > 0);
    }

    std::vector<TChunkId> DumpInputContext(TTransactionId transactionId) override
    {
        ValidatePrepared();

        auto result = WaitFor(UserJobReadController_->GetInputContext());
        THROW_ERROR_EXCEPTION_IF_FAILED(result, "Error collecting job input context");
        const auto& contexts = result.Value();

        auto chunks = DoDumpInputContext(
            contexts,
            // COMPAT(coteeq)
            transactionId ? transactionId : FromProto<TTransactionId>(UserJobSpec_.input_transaction_id()));
        YT_VERIFY(chunks.size() == 1);

        if (chunks.front() == NullChunkId) {
            THROW_ERROR_EXCEPTION("Cannot dump job context: reading has not started yet");
        }

        return chunks;
    }

    std::vector<TChunkId> DoDumpInputContext(const std::vector<TBlob>& contexts, TTransactionId transactionId)
    {
        std::vector<TChunkId> result;

        for (int index = 0; index < std::ssize(contexts); ++index) {
            // NB. We use empty data sink here, so the details like object path and account are not present in IO tags.
            // That's because this code is legacy anyway and not worth covering with IO tags.
            TFileChunkOutput contextOutput(
                JobIOConfig_->ErrorFileWriter,
                CreateFileOptions(),
                Host_->GetClient(),
                transactionId,
                NChunkClient::TDataSink(),
                Host_->GetTrafficMeter(),
                Host_->GetOutBandwidthThrottler(),
                /*writeBlocksOptions*/ {});

            const auto& context = contexts[index];
            contextOutput.Write(context.Begin(), context.Size());
            contextOutput.Finish();

            auto contextChunkId = contextOutput.GetChunkId();
            YT_TLOG_INFO("Input context chunk generated")
                .With("ChunkId", contextChunkId)
                .With("InputIndex", index);

            result.push_back(contextChunkId);
        }

        return result;
    }

    std::optional<std::string> GetFailContext() override
    {
        ValidatePrepared();

        return FailContext_;
    }

    TGetJobStderrResponse GetStderr(const TGetJobStderrOptions& options) override
    {
        ValidatePrepared();

        auto result = WaitFor(BIND([this, this_ = MakeStrong(this), options = options] {
                return ErrorOutput_->GetCurrentData(options);
            })
            .AsyncVia(ReadStderrInvoker_)
            .Run());
        THROW_ERROR_EXCEPTION_IF_FAILED(result, "Error collecting job stderr");
        return result.Value();
    }

    const TCoreInfos& GetCoreInfos() const override
    {
        return CoreInfos_;
    }

    TPollJobShellResponse PollJobShell(
        const TJobShellDescriptor& jobShellDescriptor,
        const TYsonString& parameters) override
    {
        ValidateStarted();

        if (!ShellManager_) {
            THROW_ERROR_EXCEPTION("Job shell polling is not supported");
        }

        auto response = ShellManager_->PollJobShell(jobShellDescriptor, parameters);
        if (response.LoggingContext) {
            response.LoggingContext = BuildYsonStringFluently<EYsonType::MapFragment>(EYsonFormat::Text)
                .Item("job_id").Value(Host_->GetJobId())
                .Item("operation_id").Value(Host_->GetOperationId())
                .Do([&] (TFluentMap fluent) {
                    fluent.GetConsumer()->OnRaw(response.LoggingContext);
                })
                .Finish();
        }
        return response;
    }

    std::vector<pid_t> GetPidsForInterrupt() const
    {
        std::vector<pid_t> pids;
        if (UserJobSpec_.signal_root_process_only()) {
            if (ExecutorInfo_) {
                auto processPid = ExecutorInfo_->ProcessPid;
                if (UserJobEnvironment_->IsPidNamespaceIsolationEnabled()) {
                    if (auto pid = GetPidByChildNamespacePid(processPid)) {
                        pids.push_back(*pid);
                    }
                } else {
                    pids.push_back(processPid);
                }
            }
            if (pids.empty()) {
                if (auto pid = UserJobEnvironment_->GetJobRootPid()) {
                    pids.push_back(*pid);
                }
            }
        } else {
            pids = UserJobEnvironment_->GetJobPids();
        }
        return pids;
    }

    void Interrupt() override
    {
        ValidatePrepared();

        if (!InterruptionSignalSent_.exchange(true) && UserJobSpec_.has_interruption_signal()) {
            auto signal = UserJobSpec_.interruption_signal();
            try {
                if (UserJobEnvironment_->IsPidNamespaceIsolationEnabled() && UserJobSpec_.signal_root_process_only() && Config_->UsePortoKillForSignalling) {
#ifdef _linux_
                    if (auto signalNumber = FindSignalIdBySignalName(signal)) {
                        UserJobEnvironment_->GetUserJobInstance()->Kill(*signalNumber);
                    } else {
                        THROW_ERROR_EXCEPTION("Unknown signal name")
                            .With("signal_name", signal);
                    }
#else
                    THROW_ERROR_EXCEPTION("Signalling by Porto is not supported at non-linux environment");
#endif
                } else {
                    auto pids = GetPidsForInterrupt();

                    YT_TLOG_INFO("Sending interrupt signal to user job")
                        .With("SignalName", signal)
                        .With("UserJobPids", pids);

                    auto signalerConfig = New<TSignalerConfig>();
                    signalerConfig->Pids = pids;
                    signalerConfig->SignalName = signal;
                    RunTool<TSignalerTool>(signalerConfig);

                    YT_TLOG_INFO("Interrupt signal successfully sent");
                }
            } catch (const std::exception& ex) {
                YT_TLOG_WARNING("Failed to send interrupt signal to user job")
                    .With(ex);
            }
        }

        UserJobReadController_->InterruptReader();
    }

    void Fail(TError error) override
    {
        auto jobError = TError("Job failed by node request")
            .With(std::move(error));
        YT_TLOG_DEBUG("User job failed")
            .With(jobError);
        JobErrorPromise_.TrySet(std::move(jobError));
        CleanupUserProcesses();
    }

    void GracefulAbort(TError error) override
    {
        YT_TLOG_DEBUG("User job gracefully aborted")
            .With(error);
        YT_VERIFY(error.GetCode() == NExecNode::EErrorCode::AbortByControllerAgent);
        JobErrorPromise_.TrySet(std::move(error));
        CleanupUserProcesses();
    }

    void ValidatePrepared()
    {
        if (!Prepared_) {
            THROW_ERROR_EXCEPTION(NJobProxy::EErrorCode::JobNotPrepared, "Cannot operate on job: job has not been prepared yet");
        }
    }

    void ValidateStarted()
    {
        if (!JobStarted_) {
            THROW_ERROR_EXCEPTION(NJobProxy::EErrorCode::JobNotPrepared, "Cannot operate on job: job has not been started yet");
        }
    }

    void PrepareOutputTablePipes()
    {
        auto format = ConvertTo<TFormat>(TYsonString(UserJobSpec_.output_format()));
        auto typeConversionConfig = ConvertTo<TTypeConversionConfigPtr>(format.Attributes());
        auto valueConsumers = UserJobWriteController_->CreateValueConsumers(typeConversionConfig);
        auto parsers = CreateParsersForFormat(format, valueConsumers);

        auto outputStreamCount = UserJobWriteController_->GetOutputStreamCount();
        TableOutputs_.reserve(outputStreamCount);

        for (int i = 0; i < outputStreamCount; ++i) {
            TableOutputs_.emplace_back(std::make_unique<TTableOutput>(std::move(parsers[i])));

            int jobDescriptor = UserJobSpec_.use_yamr_descriptors()
                ? 3 + i
                : 3 * i + GetJobFirstOutputTableFDFromSpec(UserJobSpec_);

            // In case of YAMR jobs dup 1 and 3 fd for YAMR compatibility
            auto wrappingError = TError("Error writing to output table %v", i);

            std::vector<int> fds = (UserJobSpec_.use_yamr_descriptors() && jobDescriptor == 3)
                ? std::vector<int>{1, jobDescriptor}
                : std::vector<int>{jobDescriptor};

            auto reader = PrepareOutputPipeReader(CreateNamedPipe(), fds, TableOutputs_[i].get(), &OutputActions_, wrappingError);
            TablePipeReaders_.push_back(std::move(reader));

            YT_TLOG_DEBUG("Output pipe reader created")
                .With("Index", i)
                .With("FDs", fds);
        }

        FinalizeActions_.push_back(BIND([this, this_ = MakeStrong(this)] {
            auto checkErrors = [&] (const std::vector<TFuture<void>>& asyncErrors) {
                auto error = WaitFor(AllSucceeded(asyncErrors));
                THROW_ERROR_EXCEPTION_IF_FAILED(error, "Error closing table output");
            };

            std::vector<TFuture<void>> flushResults;
            for (const auto& valueConsumer : UserJobWriteController_->GetAllValueConsumers()) {
                flushResults.push_back(valueConsumer->Flush());
            }
            checkErrors(flushResults);

            std::vector<TFuture<void>> closeResults;
            for (auto writer : UserJobWriteController_->GetWriters()) {
                closeResults.push_back(writer->Close());
            }
            checkErrors(closeResults);
        }));
    }

    IConnectionReaderPtr PrepareOutputPipeReader(
        TNamedPipePtr pipe,
        const std::vector<int>& jobDescriptors,
        IOutputStream* output,
        std::vector<TCallback<void()>>* actions,
        const TError& wrappingError,
        std::function<void(const IConnectionReaderPtr&, const TError&)> onError =
            [] (const IConnectionReaderPtr& /*input*/, const TError& error) {
                THROW_ERROR error;
            })
    {
        for (auto jobDescriptor : jobDescriptors) {
            // Since inside job container we see another rootfs, we must adjust pipe path.
            auto pipeConfig = TNamedPipeConfig::Create(Host_->AdjustPath(pipe->GetPath()), jobDescriptor, true);
            PipeConfigs_.emplace_back(std::move(pipeConfig));
        }

        auto asyncInput = pipe->CreateAsyncReader();

        actions->push_back(BIND([=, this, this_ = MakeStrong(this)] {
            try {
                auto totalBytes = PipeInputToOutput(asyncInput, output, BufferSize);
                YT_TLOG_INFO("Data successfully read from pipe")
                    .With("PipePath", pipe->GetPath())
                    .With("ReadBytes", totalBytes);
            } catch (const std::exception& ex) {
                auto error = wrappingError
                    .With(ex);
                YT_TLOG_ERROR("Failed to read data from pipe")
                    .With(error);

                onError(asyncInput, error);
            }
        }));

        return asyncInput;
    }

    void PrepareInputTablePipe()
    {
        if (!HasInput()) {
            YT_TLOG_DEBUG("Input table pipe is not needed")
                .With("JobType", JobType_)
                .With("IsSecondaryDistributed", Host_->GetJobSpecHelper()->GetJobSpecExt().user_job_spec().is_secondary_distributed());
            return;
        }

        int jobDescriptor = 0;
        InputPipePath_= CreateNamedPipePath();

#ifndef _linux_
        if (JobIOConfig_->UseDeliveryFencedPipeWriter) {
            THROW_ERROR_EXCEPTION("Delivery-fenced pipe writes are not supported on this platform");
        }
#endif

        EDeliveryFencedMode deliveryFencedMode = EDeliveryFencedMode::None;
        if (JobIOConfig_->UseDeliveryFencedPipeWriter) {
            deliveryFencedMode = Config_->UseNewDeliveryFencedConnection
                    ? EDeliveryFencedMode::New
                    : EDeliveryFencedMode::Old;
        }

        if (deliveryFencedMode == EDeliveryFencedMode::New) {
            if (!DeliveryFencedWriteEnabled) {
                YT_TLOG_INFO("Delivery fenced write is disabled, fail job");
                THROW_ERROR_EXCEPTION("Delivery fenced write is disabled");
            }
        }

        YT_TLOG_DEBUG("Creating input table pipe")
            .With("Path", InputPipePath_)
            .With("Permission", DefaultArtifactPermissions)
            .With("CustomCapacity", JobIOConfig_->PipeCapacity)
            .With("DeliveryFencedMode", deliveryFencedMode);

        auto pipe = TNamedPipe::Create(InputPipePath_, DefaultArtifactPermissions, JobIOConfig_->PipeCapacity);
        auto pipeConfig = TNamedPipeConfig::Create(Host_->AdjustPath(pipe->GetPath()), jobDescriptor, false);
        PipeConfigs_.emplace_back(std::move(pipeConfig));
        auto format = ConvertTo<TFormat>(TYsonString(UserJobSpec_.input_format()));

        auto reader = pipe->CreateAsyncReader();
        auto asyncOutput = pipe->CreateAsyncWriter(
            JobIOConfig_->UseDeliveryFencedPipeWriter
                ? Config_->UseNewDeliveryFencedConnection
                    ? EDeliveryFencedMode::New
                    : EDeliveryFencedMode::Old
                : EDeliveryFencedMode::None);

        TablePipeWriters_.push_back(asyncOutput);

        //! NB: Context saving effectively forces writer to ignore pipe capacity limit
        //! as it only ever flushes once the socket is closed.
        auto transferInput = UserJobReadController_->PrepareJobInputTransfer(
            asyncOutput);
        InputActions_.push_back(BIND([=] {
            try {
                auto transferComplete = transferInput();
                WaitFor(transferComplete)
                    .ThrowOnError();
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION("Table input pipe failed")
                    .With("fd", jobDescriptor)
                    .With(ex);
            }
        }));

        FinalizeActions_.push_back(BIND([=, this, this_ = MakeStrong(this)] {
            bool throwOnFailure = UserJobSpec_.check_input_fully_consumed();

            try {
#ifdef _darwin_
                // The child can consume the FIFO EOF notification. Signal EOF again for the final read.
                BlinkInputPipe();
#endif
                auto buffer = TSharedMutableRef::Allocate(1, {.InitializeStorage = false});
                auto future = reader->Read(buffer);
                auto result = WaitFor(future);
                if (!result.IsOK()) {
                    THROW_ERROR_EXCEPTION("Failed to check input stream after user process")
                        .With("fd", jobDescriptor)
                        .With(result);
                }
                // Try to read some data from the pipe.
                if (result.Value() > 0) {
                    THROW_ERROR_EXCEPTION("Input stream was not fully consumed by user process")
                        .With("fd", jobDescriptor);
                }
            } catch (const std::exception& ex) {
                YT_UNUSED_FUTURE(reader->Abort());
                NotFullyConsumed_.store(true);
                if (throwOnFailure) {
                    throw;
                }
            }
        }));
    }

    void PreparePipes()
    {
        YT_TLOG_INFO("Initializing pipes");

        // We use the following convention for designating input and output file descriptors
        // in job processes:
        //
        // The first output table file descriptor is
        // defined by the environment variable YT_FIRST_TABLE_OUTPUT_FD.
        // The default value of YT_FIRST_TABLE_OUTPUT_FD is 1 to
        // conform to the convention prior to the addition of this variable.
        //
        // fd = 0 for all table inputs
        // fd = 3 * (N - 1) + $YT_FIRST_TABLE_OUTPUT_FD for the N-th output table (if exists)
        // fd == 2 for the error stream
        // fd == 5 for statistics
        // fd == 8 for job profiles
        // e. g. for YT_FIRST_TABLE_OUTPUT_TABLE_FD = 1
        // 0 - all input tables
        // 1 - first output table
        // 2 - error stream
        // 3 - not used
        // 4 - second output table

        {
            // Configure stderr pipe.

            std::vector<int> errorOutputDescriptors = {STDERR_FILENO};
            // Redirect stdout to stderr to allow writing to stdout.
            if (UserJobSpec_.redirect_stdout_to_stderr()) {
                errorOutputDescriptors.push_back(STDOUT_FILENO);
                YT_TLOG_INFO("Redirecting stdout to stderr");
            }

            StderrPipeReader_ = PrepareOutputPipeReader(
                CreateNamedPipe(),
                errorOutputDescriptors,
                CreateErrorOutput(),
                &StderrActions_,
                TError("Error writing to stderr"),
                /*onError*/ [&] (const IConnectionReaderPtr& input, const TError& error) {
                    // We abort asyncInput for stderr.
                    // Almost all readers are aborted in `OnIOErrorOrFinished', but stderr doesn't,
                    // because we want to read and save as much stderr as possible even if job is failing.
                    // But if stderr transferring fiber itself fails, child process may hang
                    // if it wants to write more stderr. So we abort input (and therefore close the pipe) here.
                    YT_UNUSED_FUTURE(input->Abort());
                    THROW_ERROR error;
                });

            YT_TLOG_DEBUG("Stderr pipes initialized")
                .With("FDs", errorOutputDescriptors);
        }

        YT_TLOG_DEBUG("Initializing output pipes");

        PrepareOutputTablePipes();

        if (!UserJobSpec_.use_yamr_descriptors()) {
            StatisticsPipeReader_ = PrepareOutputPipeReader(
                CreateNamedPipe(),
                {JobStatisticsFD},
                CreateStatisticsOutput(),
                &OutputActions_,
                TError("Error writing custom job statistics"));

            YT_TLOG_DEBUG("Statistics pipe reader created")
                .With("FD", JobStatisticsFD);

            auto* profileOutput = [&] () -> IOutputStream* {
                if (!JobProfiler_ || !JobProfiler_->GetUserJobProfilerSpec()) {
                    return nullptr;
                }

                if (JobProfiler_->GetUserJobProfilerSpec()->Type == NScheduler::EProfilerType::Cuda) {
                    return TraceEventOutput_.get();
                }

                return JobProfiler_->GetUserJobProfileOutput();
            }();

            if (profileOutput) {
                auto pipe = CreateNamedPipe();

                auto typeStr = FormatEnum(JobProfiler_->GetUserJobProfilerSpec()->Type);
                SetEnvironmentVariable(
                    Format("YT_%v_PROFILER_PATH", to_upper(TString(typeStr))),
                    Host_->AdjustPath(pipe->GetPath()),
                    EEnvironmentVariableTarget::JobOnly);

                ProfilePipeReader_ = PrepareOutputPipeReader(
                    std::move(pipe),
                    {JobProfileFD},
                    profileOutput,
                    &StderrActions_,
                    TError("Error writing job profile"),
                    /*onError*/ [&] (const IConnectionReaderPtr& input, const TError& /*error*/) {
                        YT_UNUSED_FUTURE(input->Abort());
                        ++JobProfilerFailureCount_;
                    });

                YT_TLOG_DEBUG("Profile pipe reader created")
                    .With("FD", JobProfileFD);
            }
        }

        PrepareInputTablePipe();

        YT_TLOG_INFO("Pipes initialized");
    }

    void ApplyEnvironmentAssignment(const std::string& nameValuePair)
    {
        auto [name, value] = ParseEnvironNameValuePair(nameValuePair);
        if (value) {
            EnvironmentPairsByName_[name] = nameValuePair;
        } else if (auto it = EnvironmentPairsByName_.find(name); it != EnvironmentPairsByName_.end()) {
            // Keep the original position if the variable is set again.
            it->second.clear();
        }
    }

    void SetEnvironmentVariable(
        TStringBuf name,
        TStringBuf value,
        EEnvironmentVariableTarget target)
    {
        const bool setForBoth = target == EEnvironmentVariableTarget::JobAndSidecars;
        if (target == EEnvironmentVariableTarget::JobOnly || setForBoth) {
            EnvironmentPairsByName_[name] = Format("%v=%v", name, value);
        }
        if (target == EEnvironmentVariableTarget::SidecarsOnly || setForBoth) {
            for (auto& [_, sidecar] : Sidecars_) {
                sidecar.Environment[name] = value;
            }
        }
    }

    void PrepareEnvironment()
    {
        TPatternFormatter formatter;
        formatter.SetProperty(
            "SandboxPath",
            CombinePaths(Host_->GetSlotPath(), GetSandboxRelPath(ESandboxKind::User)));

        if (Config_->ForwardAllEnvironmentVariables) {
            for (const auto& pair : GetEnvironNameValuePairs()) {
                ApplyEnvironmentAssignment(pair);
            }
        }

        for (const auto& variable : Config_->EnvironmentVariables) {
            if (variable->ForwardToUserJob.value_or(false) && !Config_->ForwardAllEnvironmentVariables) {
                // Set environment variable if it is not forwarded yet.
                auto value = TryGetEnvValue(variable->Name).value_or("");
                ApplyEnvironmentAssignment(Format("%v=%v", variable->Name, value));
            } else if (!variable->ForwardToUserJob.value_or(true) && Config_->ForwardAllEnvironmentVariables) {
                // Unset environment variable if it should not be forwarded with all variables.
                ApplyEnvironmentAssignment(variable->Name);
            }
        }

        if (UserJobSpec_.has_network_project()) {
            SetEnvironmentVariable(
                "YT_NETWORK_PROJECT_ID",
                ToString(UserJobSpec_.network_project().id()),
                EEnvironmentVariableTarget::JobAndSidecars);
        }

        if (UserJobSpec_.enable_rpc_proxy_in_job_proxy()) {
            SetEnvironmentVariable(
                "YT_JOB_PROXY_SOCKET_PATH",
                ToString(Host_->GetJobProxyUnixDomainSocketPath()),
                EEnvironmentVariableTarget::JobOnly);
        }

        SetEnvironmentVariable(
            "YT_JOB_PROXY_GRPC_SOCKET_PATH",
            ToString(Host_->GetJobProxyGrpcUnixDomainSocketPath()),
            EEnvironmentVariableTarget::JobOnly);
        SetEnvironmentVariable(
            "YT_JOB_PROXY_HTTP_SOCKET_PATH",
            ToString(Host_->GetJobProxyHttpUnixDomainSocketPath()),
            EEnvironmentVariableTarget::JobOnly);

        // The image environment belongs to the main job. Keep $(...) patterns literal.
        for (const auto& pair : UserJobSpec_.docker_image_environment()) {
            auto [name, value] = ParseEnvironNameValuePair(pair);
            YT_VERIFY(value);
            SetEnvironmentVariable(name, *value, EEnvironmentVariableTarget::JobOnly);
        }

        for (const auto& pair : UserJobSpec_.environment()) {
            ApplyEnvironmentAssignment(formatter.Format(pair));
        }

        for (int index = 0; index < std::ssize(Ports_); ++index) {
            SetEnvironmentVariable(
                Format("YT_PORT_%v", index),
                ToString(Ports_[index]),
                EEnvironmentVariableTarget::JobAndSidecars);
        }

        if (auto jobProfilerSpec = JobProfiler_->GetUserJobProfilerSpec()) {
            auto spec = ConvertToYsonString(jobProfilerSpec, EYsonFormat::Text);
            SetEnvironmentVariable("YT_JOB_PROFILER_SPEC", spec.ToString(), EEnvironmentVariableTarget::JobOnly);

            YT_TLOG_INFO("User job profiler is enabled")
                .With("Spec", spec);
        }

        if (!UserJobSpec_.use_yamr_descriptors()) {
            int jobFirstOutputTableFD = GetJobFirstOutputTableFDFromSpec(UserJobSpec_);
            SetEnvironmentVariable(
                "YT_FIRST_OUTPUT_TABLE_FD",
                ToString(jobFirstOutputTableFD),
                EEnvironmentVariableTarget::JobOnly);
        }

        SetEnvironmentVariable("YT_NODE_HOST", Host_->GetLocalHostName(), EEnvironmentVariableTarget::JobAndSidecars);

        UserJobEnvironment_->ApplyEnvironmentVariables(
            [this] (TStringBuf name, TStringBuf value, EEnvironmentVariableTarget target) {
                SetEnvironmentVariable(name, value, target);
            });

        if (auto portoConfig = Config_->JobEnvironment.TryGetConcrete<TPortoJobEnvironmentConfig>()) {
            const bool setSidecarAddresses = !Config_->DisableNetwork && portoConfig->PortoExecutor->EnableNetworkIsolation;
            for (int index = 0; index < std::ssize(Config_->NetworkAddresses); ++index) {
                const auto& networkAddress = Config_->NetworkAddresses[index];
                // TODO(babenko): migrate to std::string
                auto name = Format("YT_IP_ADDRESS_%v", to_upper(TString(networkAddress->Name)));
                SetEnvironmentVariable(name, ToString(networkAddress->Address), EEnvironmentVariableTarget::JobOnly);

                if (setSidecarAddresses) {
                    // Exec node assigns sidecar addresses in the same order as the job's named networks.
                    for (auto& [sidecarName, sidecar] : Sidecars_) {
                        const auto& addresses = GetOrCrash(Config_->SidecarNetworkAddresses, sidecarName);
                        sidecar.Environment[name] = ToString(addresses[index]);
                    }
                }
            }
        }
    }

    void AddCustomStatistics(const INodePtr& sample)
    {
        auto guard = Guard(StatisticsLock_);
        CustomStatistics_.AddSample("custom"_L, sample);

        int customStatisticsCount = 0;
        for (const auto& [path, summary] : CustomStatistics_.Data()) {
            if (path.StartsWith("custom"_L)) {
                if (path.Path().size() > MaxCustomStatisticsPathLength) {
                    THROW_ERROR_EXCEPTION(
                        "Custom statistics path is too long: %v > %v",
                        path.Path().size(),
                        MaxCustomStatisticsPathLength);
                }
                ++customStatisticsCount;
            }

            // ToDo(psushin): validate custom statistics path does not contain $.
        }

        if (customStatisticsCount > UserJobSpec_.custom_statistics_count_limit()) {
            THROW_ERROR_EXCEPTION(
                "Custom statistics count exceeded: %v > %v",
                customStatisticsCount,
                UserJobSpec_.custom_statistics_count_limit());
        }
    }

    std::optional<TJobEnvironmentCpuStatistics> GetUserJobCpuStatistics() const override
    {
        try {
            auto statistic = UserJobEnvironment_->GetCpuStatistics()
                .ValueOrThrow();
            return statistic;
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Unable to get CPU statistics for user job")
                .With(ex);
            return std::nullopt;
        }
    }

    IJob::TStatistics GetStatistics() const override
    {
        IJob::TStatistics result;

        auto& statistics = result.Statistics;
        {
            auto guard = Guard(StatisticsLock_);
            statistics = CustomStatistics_;
        }

        if (HasInput()) {
            if (auto dataStatistics = UserJobReadController_->GetDataStatistics()) {
                result.TotalInputStatistics.DataStatistics = *dataStatistics;
            }
            statistics.AddSample("/data/input/not_fully_consumed"_SP, NotFullyConsumed_.load() ? 1 : 0);
            if (auto codecStatistics = UserJobReadController_->GetDecompressionStatistics()) {
                result.TotalInputStatistics.CodecStatistics = *codecStatistics;
            }
        }

        if (auto timingStatistics = UserJobReadController_->GetTimingStatistics()) {
            result.TimingStatistics = *timingStatistics;
        }

        result.LatencyStatistics.InputTimeToFirstReadBatch = UserJobReadController_->GetReaderTimeToFirstBatch();
        result.LatencyStatistics.InputTimeToFirstWrittenBatch = UserJobReadController_->GetWriterTimeToFirstBatch();

        auto writers = UserJobWriteController_->GetWriters();
        result.LatencyStatistics.OutputTimeToFirstReadBatch.reserve(writers.size());
        for (const auto& writer : writers) {
            result.LatencyStatistics.OutputTimeToFirstReadBatch.emplace_back(
                writer->GetTimeToFirstBatch());
            result.WriterTimingStatistics.emplace_back(
                writer->GetTimingStatistics());
        }

        for (const auto& writeBlocksOptions : UserJobWriteController_->GetOutputWriteBlocksOptions()) {
            result.ChunkWriterStatistics.push_back(writeBlocksOptions.ClientOptions.ChunkWriterStatistics);
        }

        for (const auto& writer : writers) {
            result.OutputStatistics.emplace_back() = {
                .DataStatistics = writer->GetDataStatistics(),
                .CodecStatistics = writer->GetCompressionStatistics(),
            };
        }

        // Job environment statistics.
        if (Prepared_) {
            if (auto userJobCpuStatistics = GetUserJobCpuStatistics()) {
                statistics.AddSample("/user_job/cpu"_SP, *userJobCpuStatistics);
            }

            try {
                auto blockIOStatistics = UserJobEnvironment_->GetBlockIOStatistics()
                    .ValueOrThrow();
                statistics.AddSample("/user_job/block_io"_SP, blockIOStatistics);
            } catch (const std::exception& ex) {
                YT_TLOG_WARNING("Unable to get block io statistics for user job")
                    .With(ex);
            }

            try {
                auto networkStatistics = UserJobEnvironment_->GetNetworkStatistics()
                    .ValueOrThrow();
                if (networkStatistics) {
                    statistics.AddSample("/user_job/network"_SP, *networkStatistics);
                }
            } catch (const std::exception& ex) {
                YT_TLOG_WARNING("Unable to get network statistics for user job")
                    .With(ex);
            }

            statistics.AddSample("/user_job/woodpecker"_SP, Woodpecker_ ? 1 : 0);
        }

        if (auto time = UserContainerFinalizationTime_.load()) {
            statistics.AddSample("/user_job/finalization_time"_SP, time->MilliSeconds());
        }

        try {
            TmpfsManager_->DumpTmpfsStatistics(&statistics, "/user_job"_SP);
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Failed to dump user job tmpfs statistics")
                .With(ex);
        }

        try {
            MemoryTracker_->DumpMemoryUsageStatistics(&statistics, "/user_job"_SP);
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Failed to dump user job memory usage statistics")
                .With(ex);
        }

        YT_VERIFY(UserJobSpec_.memory_limit() > 0);
        statistics.AddSample("/user_job/memory_limit"_SP, UserJobSpec_.memory_limit());
        statistics.AddSample("/user_job/memory_reserve"_SP, UserJobSpec_.memory_reserve());

        // TODO(pavook) repeating calculation code?
        statistics.AddSample(
            "/user_job/memory_reserve_factor_x10000"_SP,
            static_cast<int>((1e4 * UserJobSpec_.memory_reserve()) / UserJobSpec_.memory_limit()));

        // Pipe statistics.
        if (Prepared_) {
            IJob::TStatistics::TMultiPipeStatistics pipeStatistics;

            if (HasInput()) {
                pipeStatistics.InputPipeStatistics = {
                    .ConnectionStatistics = TablePipeWriters_[0]->GetWriteStatistics(),
                    .Bytes = TablePipeWriters_[0]->GetWriteByteCount(),
                };
            }

            for (int i = 0; i < std::ssize(TablePipeReaders_); ++i) {
                const auto& tablePipeReader = TablePipeReaders_[i];

                auto& outputPipeStatistics = pipeStatistics.OutputPipeStatistics.emplace_back();
                outputPipeStatistics = {
                    .ConnectionStatistics = tablePipeReader->GetReadStatistics(),
                    .Bytes = tablePipeReader->GetReadByteCount(),
                };

                pipeStatistics.TotalOutputPipeStatistics.ConnectionStatistics.IdleDuration += outputPipeStatistics.ConnectionStatistics.IdleDuration;
                pipeStatistics.TotalOutputPipeStatistics.ConnectionStatistics.BusyDuration += outputPipeStatistics.ConnectionStatistics.BusyDuration;
                pipeStatistics.TotalOutputPipeStatistics.Bytes += outputPipeStatistics.Bytes;
            }

            result.PipeStatistics = pipeStatistics;
        }

        statistics.AddSample("/user_job/profiler_failure_count"_SP, JobProfilerFailureCount_);

        return result;
    }

    TJobProxyOrchidInfo GetOrchidInfo() override
    {
        TJobProxyOrchidInfo info;

        if (JobType_ == EJobType::Vanilla) {
            info.JobIOInfo.BufferRowCount = JobIOConfig_->BufferRowCount;
        } else {
            info.JobIOInfo.BufferRowCount = UserJobReadController_->CurrentBufferRowCount();
        }

        if (auto lastProgressSaveTime = LastProgressSaveTime_.load();
            lastProgressSaveTime != TInstant::Zero())
        {
            info.LastProgressSaveTime = lastProgressSaveTime;
        }

        return info;
    }

    bool HasJobTrace() const override
    {
        if (!JobProfiler_ || !JobProfiler_->GetUserJobProfilerSpec()) {
            return false;
        }

        return TraceConsumer_.GetHasTrace();
    }

    void FinalizeJobTrace() override
    {
        TraceEventProcessor_->FinishGlobalTrace();
    }

    void OnIOErrorOrFinished(const TError& error, TStringBuf reason)
    {
        if (error.IsOK() || error.FindMatching(NNet::EErrorCode::Aborted)) {
            return;
        }

        if (!JobErrorPromise_.TrySet(error)) {
            return;
        }

        YT_TLOG_ERROR("Job IO failed, aborting")
            .With("Reason", reason)
            .With(error);

        CleanupUserProcesses();

        for (const auto& reader : TablePipeReaders_) {
            YT_UNUSED_FUTURE(reader->Abort());
        }

        for (const auto& writer : TablePipeWriters_) {
            YT_UNUSED_FUTURE(writer->Abort());
        }

        if (StatisticsPipeReader_) {
            YT_UNUSED_FUTURE(StatisticsPipeReader_->Abort());
        }

        if (!JobStarted_) {
            // If start action didn't finish successfully, stderr could have stayed closed,
            // and output action may hang.
            // But if job is started we want to save as much stderr as possible
            // so we don't close stderr in that case.
            YT_UNUSED_FUTURE(StderrPipeReader_->Abort());

            if (ProfilePipeReader_) {
                YT_UNUSED_FUTURE(ProfilePipeReader_->Abort());
            }
        }
    }

    std::string GetExecutorConfigPath() const
    {
        const static std::string ExecutorConfigFileName = "executor_config.yson";

        return CombinePaths(NFs::CurrentWorkingDirectory(), ExecutorConfigFileName);
    }

    void PrepareExecutorConfig()
    {
        auto executorConfig = New<TUserJobExecutorConfig>();

        if (UserJobSpec_.enable_debug_command_line_arguments()) {
            executorConfig->Command = Format(
                "%v --job-id %v --operation-id %v",
                UserJobSpec_.shell_command(),
                JobId_,
                Host_->GetOperationId());
        } else {
            executorConfig->Command = UserJobSpec_.shell_command();
        }

        executorConfig->JobId = ToString(JobId_);

        if (UserJobSpec_.close_stdout_if_unused()) {
            executorConfig->StdoutUnusedAction = EStdoutUnusedAction::Close;
        } else if (JobEnvironmentType_ == EJobEnvironmentType::Porto) {
            // No need to redirect stdout to devnull in case of porto environment since stdout
            // is redirected to reserved buffer (container stderr) by default.
            executorConfig->StdoutUnusedAction = EStdoutUnusedAction::Leave;
        } else {
            executorConfig->StdoutUnusedAction = EStdoutUnusedAction::RedirectToDevNull;
        }

        if (UserJobSpec_.has_core_table_spec() || UserJobSpec_.force_core_dump()) {
#ifdef _asan_enabled_
            YT_TLOG_WARNING("Core dumps are not allowed in ASAN build");
#else
            executorConfig->EnableCoreDump = true;
#endif
        }

        const auto& executorStderrPath = Host_->GetConfig()->ExecutorStderrPath;
        if (executorStderrPath) {
            executorConfig->StderrPath = *executorStderrPath;
        }

        if (UserId_) {
            executorConfig->Uid = *UserId_;
        }

        executorConfig->Pipes = PipeConfigs_;

        executorConfig->Environment.reserve(EnvironmentPairsByName_.size());
        for (const auto& [_, variable] : EnvironmentPairsByName_) {
            if (!variable.empty()) {
                executorConfig->Environment.push_back(variable);
            }
        }

        {
            auto connectionConfig = New<TUserJobSynchronizerConnectionConfig>();
            auto processWorkingDirectory = CombinePaths(Host_->GetPreparationPath(), GetSandboxRelPath(ESandboxKind::User));
            connectionConfig->BusClientConfig->UnixDomainSocketPath = GetRelativePath(processWorkingDirectory, *Config_->BusServer->UnixDomainSocketPath);
            executorConfig->UserJobSynchronizerConnectionConfig = connectionConfig;
        }

        auto executorConfigPath = GetExecutorConfigPath();
        try {
            TFile configFile(executorConfigPath, CreateAlways | WrOnly | Seq | CloseOnExec);
            TUnbufferedFileOutput output(configFile);
            NYson::TBufferedYsonWriter writer(&output, EYsonFormat::Pretty);
            Serialize(executorConfig, &writer);
            writer.Flush();
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION("Failed to write executor config into %v", executorConfigPath)
                .With(ex);
        }
    }

    void DoJobIO()
    {
        auto onIOError = BIND([this, this_ = MakeStrong(this)] (const TError& error) {
            OnIOErrorOrFinished(error, "Job input/output error");
        });

        auto onStartIOError = BIND([this, this_ = MakeStrong(this)] (const TError& error) {
            OnIOErrorOrFinished(error, "Executor input/output error");
        });

        auto onProcessFinished = BIND([=, this, this_ = MakeStrong(this)] (const TError& userJobError) {
            YT_TLOG_INFO("Process finished")
                .With("UserJobError", userJobError);

            OnIOErrorOrFinished(userJobError, "Job control process has finished");

            // If process has crashed before sending notification we stuck
            // on waiting executor promise, so set it here.
            // Do this after JobProxyError is set (if necessary).
            ExecutorPreparedPromise_.TrySet(TExecutorInfo{});
        });

        auto runActions = [&] (
            const std::vector<TCallback<void()>>& actions,
            const NYT::TCallback<void(const TError&)>& onError,
            IInvokerPtr invoker)
        {
            std::vector<TFuture<void>> result;
            for (const auto& action : actions) {
                auto asyncError = BIND(action)
                    .AsyncVia(invoker)
                    .Run();
                result.emplace_back(asyncError.Apply(onError));
            }
            return result;
        };

        auto processFinished = ProcessFinished_.Apply(onProcessFinished);

        // Wait until executor opens and dup named pipes.
        YT_TLOG_INFO("Waiting for signal from executor");
        ExecutorInfo_ = WaitFor(ExecutorPreparedPromise_.ToFuture())
            .ValueOrThrow();

        if (!ShouldAccountTmpfsDuringPreparation()) {
            MemoryWatchdogExecutor_->Start();
        }

        ThrashingDetector_->Start();

        if (!JobErrorPromise_.IsSet()) {
            Host_->OnPrepared();
            // Now writing pipe is definitely ready, so we can start blinking.
            InputPipeBlinker_->Start();
            JobStarted_ = true;
        } else if (!ExecutorInfo_ || ExecutorInfo_->ProcessPid == 0) {
            // Actually, ExecutorInfo_ must be non-null at this point, since it is
            // explicitly set a few lines before. We still keep the condition as a
            // defensive measure from possible future code changes.
            YT_TLOG_ERROR("Failed to prepare executor")
                .With(JobErrorPromise_.GetOrCrash());
            return;
        }
        YT_TLOG_INFO("Start actions finished")
            .With("UserProcessPid", ExecutorInfo_->ProcessPid);
        auto inputFutures = runActions(InputActions_, onIOError, PipeIOPool_->GetInvoker());
        auto outputFutures = runActions(OutputActions_, onIOError, PipeIOPool_->GetInvoker());
        auto stderrFutures = runActions(StderrActions_, onIOError, ReadStderrInvoker_);

        // First, wait for all job output pipes.
        // If job successfully completes or dies prematurely, they close automatically.
        WaitFor(AllSet(outputFutures))
            .ThrowOnError();
        YT_TLOG_INFO("Output actions finished");

        WaitFor(AllSet(stderrFutures))
            .ThrowOnError();
        YT_TLOG_INFO("Error actions finished");

        TWallTimer userContainerFinalizationTimer;

        // Then, wait for job process to finish.
        // Theoretically, process could have explicitly closed its output pipes
        // but still be doing some computations.
        YT_VERIFY(WaitFor(processFinished).IsOK());
        YT_TLOG_INFO("Job process finished")
            .With("Error", JobErrorPromise_.ToFuture().TryGet());

        UserContainerFinalizationTime_.store(userContainerFinalizationTimer.GetElapsedTime());

        // Abort input pipes unconditionally.
        // If the job didn't read input to the end, pipe writer could be blocked,
        // because we didn't close the reader end (see check_input_fully_consumed).
        for (const auto& writer : TablePipeWriters_) {
            YT_UNUSED_FUTURE(writer->Abort());
        }

        // Now make sure that input pipes are also completed.
        WaitFor(AllSet(inputFutures))
            .ThrowOnError();
        YT_TLOG_INFO("Input actions finished");
    }

    void FinalizeJobIO()
    {
        for (const auto& action : FinalizeActions_) {
            try {
                action.Run();
            } catch (const std::exception& ex) {
                JobErrorPromise_.TrySet(ex);
            }
        }
    }

    void CheckMemoryUsage()
    {
        i64 memoryUsage;
        try {
            memoryUsage = MemoryTracker_->GetMemoryUsage();
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Failed to get user job memory usage")
                .With(ex);
            return;
        }

        auto memoryLimit = UserJobSpec_.memory_limit();
        YT_TLOG_DEBUG("Checking memory usage")
            .With("MemoryUsage", memoryUsage)
            .With("MemoryLimit", memoryLimit);

        if (memoryUsage > memoryLimit && Config_->CheckUserJobMemoryLimit) {
            auto memoryStatistics = MemoryTracker_->GetMemoryStatistics();

            auto processesStatistics = memoryStatistics->ProcessesStatistics;
            std::sort(
                processesStatistics.begin(),
                processesStatistics.end(),
                [] (const TProcessMemoryStatisticsPtr& lhs, const TProcessMemoryStatisticsPtr& rhs) {
                    return lhs->Rss > rhs->Rss;
                });

            YT_TLOG_INFO("Memory limit exceeded");
            auto error = TError(
                NJobProxy::EErrorCode::MemoryLimitExceeded,
                "Memory limit exceeded")
                .With("usage", memoryUsage)
                .With("limit", memoryLimit)
                .With("tmpfs_usage", memoryStatistics->Total.TmpfsUsage)
                .With("processes", processesStatistics);
            JobErrorPromise_.TrySet(error);
            CleanupUserProcesses();
        }

        Host_->SetUserJobMemoryUsage(memoryUsage);

        if (!Prepared_) {
            return;
        }

        if (UserJobSpec_.has_memory_reserve() && Config_->OomScoreAdjOnExceededMemoryReserve.has_value()) {
            int targetOomScore = memoryUsage > UserJobSpec_.memory_reserve() ? *Config_->OomScoreAdjOnExceededMemoryReserve : 0;
            SetOomScoreAdj(targetOomScore);
        }

        if (Config_->CheckUserJobOomKill) {
            if (auto oomKillCount = UserJobEnvironment_->GetJobOomKillCount(); oomKillCount.value_or(0)) {
                YT_TLOG_INFO("Out of memory kill detected")
                    .With("OomKillCount", *oomKillCount);
                CleanupUserProcesses();
            }
        }
    }

    void CheckThrashing()
    {
        i64 currentFaultCount;
        try {
            currentFaultCount = UserJobEnvironment_->GetMajorPageFaultCount();
        } catch (const std::exception& ex) {
            YT_TLOG_ERROR("Error getting information about major page faults in user job container")
                .With(ex);
            return;
        }

        if (currentFaultCount != LastMajorPageFaultCount_) {
            HandleMajorPageFaultCountIncrease(currentFaultCount);
        }
    }

    void HandleMajorPageFaultCountIncrease(i64 currentFaultCount)
    {
        auto config = Config_->JobEnvironment->JobThrashingDetector;
        YT_TLOG_DEBUG("Increased rate of major page faults in user job container detected")
            .With("OldMajorPageFaultCount", LastMajorPageFaultCount_)
            .With("NewMajorPageFaultCount", currentFaultCount)
            .With("Delta", currentFaultCount - LastMajorPageFaultCount_)
            .With("Threshold", config->MajorPageFaultCountLimit)
            .With("Period", config->CheckPeriod)
            .With("PageFaultLimitOverflowCount", PageFaultLimitOverflowCount_);

        if (config->Enabled &&
            currentFaultCount - LastMajorPageFaultCount_ > config->MajorPageFaultCountLimit)
        {
            ++PageFaultLimitOverflowCount_;

            if (PageFaultLimitOverflowCount_ > config->LimitOverflowCountThresholdToAbortJob) {
                YT_TLOG_DEBUG("Too many times in a row page fault count limit was violated, aborting job")
                    .With("PageFaultLimitOverflowCountThresholdToAbortJob", config->LimitOverflowCountThresholdToAbortJob)
                    .With("MajorPageFaultCountLimit", config->MajorPageFaultCountLimit)
                    .With("CheckPeriod", config->CheckPeriod);
                Host_->OnJobMemoryThrashing();
            }
        } else {
            PageFaultLimitOverflowCount_ = 0;
        }

        LastMajorPageFaultCount_ = currentFaultCount;
    }

    void CheckBlockIOUsage()
    {
        std::optional<TJobEnvironmentBlockIOStatistics> blockIOStats;
        try {
            blockIOStats = UserJobEnvironment_->GetBlockIOStatistics()
                .ValueOrThrow();
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Unable to get block io statistics to find a woodpecker")
                .With(ex);
            return;
        }

        auto validBlockStats = [] (const std::optional<TJobEnvironmentBlockIOStatistics>& blockStats) {
            return
                blockStats &&
                blockStats->IOOps.has_value() &&
                blockStats->IOReadOps.has_value();
        };

        if (validBlockStats(blockIOStats)) {
            if (UserJobSpec_.has_iops_threshold() &&
                blockIOStats->IOOps.value() > static_cast<i64>(UserJobSpec_.iops_threshold()) &&
                !Woodpecker_)
            {
                YT_TLOG_INFO("Woodpecker detected")
                    .With("IORead", blockIOStats->IOReadOps.value())
                    .With("IOTotal", blockIOStats->IOOps.value())
                    .With("Threshold", UserJobSpec_.iops_threshold());
                Woodpecker_ = true;

                if (UserJobSpec_.has_iops_throttler_limit()) {
                    YT_TLOG_INFO("Setting IO throttle")
                        .With("Iops", UserJobSpec_.iops_throttler_limit());
                    UserJobEnvironment_->SetIOThrottle(UserJobSpec_.iops_throttler_limit());
                }
            }
        } else {
            YT_TLOG_WARNING("Cannot get block io statistics from job environment");
        }
    }

    void OnJobTimeLimitExceeded()
    {
        auto error = TError(
            NJobProxy::EErrorCode::JobTimeLimitExceeded,
            "Job time limit exceeded")
            .With("limit", UserJobSpec_.job_time_limit());
        JobErrorPromise_.TrySet(error);
        CleanupUserProcesses();
    }

    // NB(psushin): YT-5629.
    void BlinkInputPipe() const
    {
        if (!HasInput()) {
            return;
        }

        // This method is called after preparation and before finalization.
        // Reader must be opened and ready, so open must succeed.
        // Still an error can occur in case of external forced sandbox clearance (e.g. in integration tests).
        auto fd = HandleEintr(::open, InputPipePath_.c_str(), O_WRONLY |  O_CLOEXEC | O_NONBLOCK);
        if (fd >= 0) {
            ::close(fd);
        } else {
            YT_TLOG_WARNING("Failed to blink input pipe")
                .With("Path", InputPipePath_)
                .With(TError::FromSystem());
        }
    }

    static NContainers::EEnablePorto TranslateEnablePorto(NScheduler::EEnablePorto value)
    {
        switch (value) {
            case NScheduler::EEnablePorto::None:    return NContainers::EEnablePorto::None;
            case NScheduler::EEnablePorto::Isolate: return NContainers::EEnablePorto::Isolate;
            default:                                YT_ABORT();
        }
    }

    bool ShouldAccountTmpfsDuringPreparation() const
    {
        return UserJobSpec_.enable_adaptive_tmpfs_memory_reserve() && TmpfsManager_->HasTmpfsVolumes();
    }

    bool HasInput() const override
    {
        return JobType_ != EJobType::Vanilla && !Host_->GetJobSpecHelper()->GetJobSpecExt().user_job_spec().is_secondary_distributed();
    }

    void OnProgressSaved(TInstant when) override
    {
        LastProgressSaveTime_.store(when);
    }

    std::optional<TInstant> GetLastProgressSaveTime() override
    {
        if (auto time = LastProgressSaveTime_.load(); time != TInstant::Zero()) {
            return time;
        } else {
            return std::nullopt;
        }
    }

    void SetOomScoreAdj(int score)
    {
        // We have two possible approaches here: either mark only the root process for an oom kill
        // or mark them all.
        //
        // The downsides of the former approach are that root processes are not representative of
        // the job's memory consumption, and might not contain enough memory in themselves to
        // satisfy the oom killer as there's generally no guarantee that its children would be
        // reaped immediately after the parent, so it might potentially move on to reap innocent jobs.
        //
        // The downside of the latter approach is that killing a child within a job leaves it in an
        // undefined state which is generally undesirable. It could be mitigated by setting
        // memory.oom.group if cgroup v2 is available, or by monitoring for oom kills and finishing
        // off any job that had one.
        //
        // Here, we go with the latter approach.

        // TODO(dann239): Set memory.oom.group if cgroup v2 is available.
        // TODO(dann239): Monitor for oom kills and finish off any job that had one.

        std::vector<pid_t> pids;

        try {
            if (auto maybePid = UserJobEnvironment_->GetJobRootPid()) {
                pids.push_back(*maybePid);
            }
            for (auto pid : UserJobEnvironment_->GetJobPids()) {
                pids.push_back(pid);
            }
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Error getting user process PIDs")
                .With(ex);
            return;
        }

        const THashMap<pid_t, int> oldOomScoreAdjs = std::move(OomScoreAdjs_);
        OomScoreAdjs_.clear();

        for (auto pid : pids) {
            if (auto oldIt = oldOomScoreAdjs.find(pid); oldIt != oldOomScoreAdjs.end()) {
                auto newIt = OomScoreAdjs_.emplace(*oldIt).first;
                bool success = Host_->UpdateOomScoreAdj(pid, &newIt->second, score);
                if (!success) {
                    OomScoreAdjs_.erase(newIt);
                }
            } else {
                bool success = Host_->UpdateOomScoreAdj(pid, /*mutableExpectedScoreAdj*/ nullptr, score);
                if (success) {
                    OomScoreAdjs_.emplace(pid, score);
                }
            }
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

IJobPtr CreateUserJob(
    IJobHostPtr host,
    const TUserJobSpec& userJobSpec,
    TJobId jobId,
    EJobType jobType,
    const std::vector<int>& ports,
    std::unique_ptr<TUserJobWriteController> userJobWriteController)
{
    return New<TUserJob>(
        host,
        userJobSpec,
        jobId,
        jobType,
        std::move(ports),
        std::move(userJobWriteController));
}

#else

IJobPtr CreateUserJob(
    IJobHostPtr host,
    const TUserJobSpec& UserJobSpec_,
    TJobId jobId,
    const std::vector<int>& ports,
    std::unique_ptr<TUserJobWriteController> userJobWriteController)
{
    THROW_ERROR_EXCEPTION("Streaming jobs are supported only under Unix");
}

#endif

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NJobProxy
