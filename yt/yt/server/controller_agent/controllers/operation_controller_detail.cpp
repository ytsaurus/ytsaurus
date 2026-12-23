#include "operation_controller_detail.h"

#include "auto_merge_task.h"
#include "common_profilers.h"
#include "common_state.h"
#include "helpers.h"
#include "input_transaction_manager.h"
#include "job_helpers.h"
#include "job_info.h"
#include "journal_nbd_helpers.h"
#include "sink.h"
#include "spec_manager.h"
#include "task.h"

#include <yt/yt/server/controller_agent/chunk_list_pool.h>
#include <yt/yt/server/controller_agent/config.h>
#include <yt/yt/server/controller_agent/counter_manager.h>
#include <yt/yt/server/controller_agent/intermediate_chunk_scraper.h>
#include <yt/yt/server/controller_agent/operation.h>
#include <yt/yt/server/controller_agent/private.h>
#include <yt/yt/server/controller_agent/scheduling_context.h>

#include <yt/yt/server/controller_agent/controllers/job_memory.h>
#include <yt/yt/server/controller_agent/controllers/live_preview.h>

#include <yt/yt/server/lib/chunk_pools/helpers.h>
#include <yt/yt/server/lib/chunk_pools/multi_chunk_pool.h>

#include <yt/yt/server/lib/controller_agent/job_report.h>
#include <yt/yt/server/lib/controller_agent/network_project.h>

#include <yt/yt/server/lib/scheduler/helpers.h>
#include <yt/yt/server/lib/scheduler/public.h>

#include <yt/yt/server/lib/tablet_node/public.h>

#include <yt/yt/server/lib/misc/job_reporter.h>
#include <yt/yt/server/lib/misc/job_table_schema.h>

#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/chunk_client/chunk_spec_fetcher.h>
#include <yt/yt/ytlib/chunk_client/chunk_teleporter.h>
#include <yt/yt/ytlib/chunk_client/data_slice.h>
#include <yt/yt/ytlib/chunk_client/data_slice_descriptor.h>
#include <yt/yt/ytlib/chunk_client/helpers.h>
#include <yt/yt/ytlib/chunk_client/input_chunk.h>
#include <yt/yt/ytlib/chunk_client/input_chunk_slice.h>

#include <yt/yt/ytlib/controller_agent/helpers.h>

#include <yt/yt/ytlib/controller_agent/proto/job.pb.h>

#include <yt/yt/ytlib/cell_master_client/cell_directory.h>
#include <yt/yt/ytlib/cell_master_client/cell_directory_synchronizer.h>

#include <yt/yt/ytlib/cypress_client/rpc_helpers.h>

#include <yt/yt/ytlib/event_log/event_log.h>

#include <yt/yt/ytlib/hive/hive_service_proxy.h>

#include <yt/yt/ytlib/object_client/helpers.h>
#include <yt/yt/ytlib/object_client/master_ypath_proxy.h>
#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/ytlib/security_client/helpers.h>

#include <yt/yt/ytlib/query_client/functions_cache.h>

#include <yt/yt/ytlib/scheduler/helpers.h>
#include <yt/yt/ytlib/scheduler/job_resources_helpers.h>

#include <yt/yt/ytlib/table_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/table_client/chunk_slice_fetcher.h>
#include <yt/yt/ytlib/table_client/columnar_statistics_fetcher.h>
#include <yt/yt/ytlib/table_client/helpers.h>
#include <yt/yt/ytlib/table_client/schema.h>
#include <yt/yt/ytlib/table_client/table_ypath_proxy.h>

#include <yt/yt/ytlib/file_client/file_ypath_proxy.h>

#include <yt/yt/ytlib/tablet_client/backup.h>
#include <yt/yt/ytlib/tablet_client/bulk_insert_locking.h>
#include <yt/yt/ytlib/tablet_client/helpers.h>

#include <yt/yt/ytlib/transaction_client/action.h>
#include <yt/yt/ytlib/transaction_client/helpers.h>
#include <yt/yt/ytlib/transaction_client/transaction_service_proxy.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/config.h>
#include <yt/yt/ytlib/api/native/connection.h>
#include <yt/yt/ytlib/api/native/transaction.h>

#include <yt/yt/ytlib/api/native/proto/transaction_actions.pb.h>

#include <yt/yt/library/heavy_schema_validation/schema_validation.h>

#include <yt/yt/library/query/engine_api/range_inferrer.h>

#include <yt/yt/library/query/base/coordination_helpers.h>
#include <yt/yt/library/query/base/query.h>
#include <yt/yt/library/query/base/query_preparer.h>

#include <yt/yt/library/ytprof/heap_profiler.h>

#include <yt/yt/library/coredumper/coredumper.h>

#include <yt/yt/client/security_client/acl.h>
#include <yt/yt/client/security_client/helpers.h>

#include <yt/yt/client/chunk_client/data_statistics.h>
#include <yt/yt/client/chunk_client/helpers.h>
#include <yt/yt/client/chunk_client/read_limit.h>

#include <yt/yt/client/job_tracker_client/public.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/table_client/check_schema_compatibility.h>
#include <yt/yt/client/table_client/merge_table_schemas.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/client/tablet_client/public.h>

#include <yt/yt/client/transaction_client/public.h>
#include <yt/yt/client/transaction_client/timestamp_provider.h>

#include <yt/yt/client/api/transaction.h>

#include <yt/yt/library/re2/re2.h>

#include <yt/yt/library/erasure/impl/codec.h>

#include <yt/yt/library/profiling/solomon/registry.h>

#include <yt/yt/core/actions/cancelable_context.h>
#include <yt/yt/core/actions/codicil_guarded_invoker.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/fair_share_invoker_pool.h>
#include <yt/yt/core/concurrency/periodic_yielder.h>

#include <yt/yt/core/misc/backtrace.h>
#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/error.h>
#include <yt/yt/core/misc/expiration_verifier.h>
#include <yt/yt/core/misc/finally.h>
#include <yt/yt/core/misc/fs.h>
#include <yt/yt/core/misc/statistics.h>

#include <yt/yt/core/profiling/timing.h>

#include <yt/yt/core/ytree/composite_map.h>
#include <yt/yt/core/ytree/virtual.h>
#include <yt/yt/core/ytree/ypath_resolver.h>
#include <yt/yt/core/ytree/yson_struct_update.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

#include <yt/yt/core/logging/fluent_log.h>

#include <yt/yt/core/phoenix/schemas.h>
#include <yt/yt/core/phoenix/type_registry.h>

#include <yt/yt/library/numeric/algorithm_helpers.h>

#include <library/cpp/yt/memory/chunked_input_stream.h>

#include <library/cpp/yt/string/stream.h>

#include <library/cpp/iterator/concatenate.h>
#include <library/cpp/iterator/zip.h>

#include <util/generic/algorithm.h>
#include <util/generic/cast.h>
#include <util/generic/vector.h>

#include <util/random/random.h>

#include <util/system/compiler.h>

#include <functional>

namespace NYT::NControllerAgent::NControllers {

using namespace NApi;
using namespace NChunkClient;
using namespace NChunkPools;
using namespace NCodegen;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NEventLog;
using namespace NFileClient;
using namespace NFormats;
using namespace NJobTrackerClient;
using namespace NLogging;
using namespace NNodeTrackerClient;
using namespace NObjectClient;
using namespace NQueryClient;
using namespace NRpc;
using namespace NScheduler;
using namespace NSecurityClient;
using namespace NServer;
using namespace NStatisticPath;
using namespace NTableClient;
using namespace NTabletClient;
using namespace NTransactionClient;
using namespace NVectorHdrf;
using namespace NYPath;
using namespace NYTProf;
using namespace NYTree;
using namespace NYson;

using NYT::FromProto;
using NYT::ToProto;

using NControllerAgent::NProto::TJobResultExt;
using NControllerAgent::NProto::TJobSpec;
using NControllerAgent::NProto::TJobSpecExt;
using NJobTrackerClient::EJobState;
using NNodeTrackerClient::TNodeId;
using NProfiling::TCpuInstant;
using NTableClient::NProto::TBoundaryKeysExt;
using NTableClient::NProto::THeavyColumnStatisticsExt;
using NTabletNode::DefaultMaxOverlappingStoreCount;

using std::placeholders::_1;

////////////////////////////////////////////////////////////////////////////////

namespace {

TError GetMaxFailedJobCountReachedError(int maxFailedJobCount)
{
    return TError(NScheduler::EErrorCode::MaxFailedJobsLimitExceeded, "Failed jobs limit exceeded")
        .With("max_failed_job_count", maxFailedJobCount);
}

TError MakeControllerCrashError(const TAssertionFailedException& ex, TOperationId operationId)
{
    return TError(
        NScheduler::EErrorCode::OperationControllerCrashed,
        "Operation controller crashed; please file a ticket at YTADMINREQ and attach a link to this operation")
        .With("failed_condition", ex.GetExpression())
        .With("stack_trace", ex.GetStackTrace())
        .With("core_path", ex.GetCorePath())
        .With("operation_id", operationId);
}

void ValidateLayerMedium(
    const std::vector<std::string>& allowedMedia,
    const TRichYPath& layerPath,
    const std::string& primaryMedium)
{
    if (std::ranges::find(allowedMedia, primaryMedium) == allowedMedia.end()) {
        THROW_ERROR_EXCEPTION(
            "Layer %v is stored on medium %Qv which is not allowed on this cluster; allowed layer media: %v",
            layerPath,
            primaryMedium,
            allowedMedia)
            .With("layer_path", layerPath.GetPath())
            .With("primary_medium", primaryMedium);
    }
}

TSchedulingTagFilter GetFinalSchedulingTagFilter(
    const TBooleanFormula& operationSpecFilter,
    const TPoolTreeControllerSettingsMap& poolTreeControllerSettingsMap)
{
    TSchedulingTagFilter filter;
    for (const auto& [treeName, settings] : poolTreeControllerSettingsMap) {
        filter = filter.IsEmpty()
            ? settings.SchedulingTagFilter
            : filter | settings.SchedulingTagFilter;
    }

    return filter & TSchedulingTagFilter(operationSpecFilter);
}

template <typename T>
void DestroyViaHeavyInvoker(T value)
{
    NRpc::TDispatcher::Get()
        ->GetCompressionPoolInvoker()
        ->Invoke(BIND([dump = std::move(value)] () { Y_UNUSED(dump); }));
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TOperationControllerBase::TOperationControllerBase(
    TOperationSpecBasePtr spec,
    TControllerAgentConfigPtr config,
    TOperationOptionsPtr options,
    IOperationControllerHostPtr host,
    TOperation* operation)
    : Host_(std::move(host))
    , Config_(std::move(config))
    , OperationId_(operation->GetId())
    , OperationType_(operation->GetType())
    , StartTime_(operation->GetStartTime())
    , AuthenticatedUser_(operation->GetAuthenticatedUser())
    , SecureVault_(operation->GetSecureVault())
    , UserTransactionId_(operation->GetUserTransactionId())
    , Logger([&] {
        auto logger = ControllerLogger();
        logger = logger.WithTag("OperationId", OperationId_);
        if (spec->EnableTraceLogging) {
            logger = logger.WithMinLevel(ELogLevel::Trace);
        }
        return logger;
    }())
    , CoreNotes_({Format("OperationId: %v", OperationId_)})
    , AccessControlRule_(
        operation->GetAcoName()
            ? TAccessControlRule(*operation->GetAcoName())
            : TAccessControlRule(operation->GetAcl()))
    , ControllerEpoch_(operation->GetControllerEpoch())
    , CancelableContext_(New<TCancelableContext>())
    , ChunkScraperHeavyInvoker_(Host_->GetChunkScraperHeavyThreadPoolInvoker())
    , DiagnosableInvokerPool_(CreateEnumIndexedProfiledFairShareInvokerPool<EOperationControllerQueue>(
        CreateCodicilGuardedInvoker(
            CreateSerializedInvoker(Host_->GetControllerThreadPoolInvoker(), "operation_controller_base"),
            Format(
                "OperationId: %v\nAuthenticatedUser: %v",
                OperationId_,
                AuthenticatedUser_)),
        CreateFairShareCallbackQueue,
        Config_->InvokerPoolTotalTimeAggregationPeriod,
        "OperationController",
        NProfiling::TSolomonRegistry::Get()))
    , InvokerPool_(DiagnosableInvokerPool_)
    , SuspendableInvokerPool_(TransformInvokerPool(InvokerPool_, CreateSuspendableInvoker))
    , CancelableInvokerPool_(TransformInvokerPool(
        SuspendableInvokerPool_,
        BIND(&TCancelableContext::CreateInvoker, CancelableContext_)))
    , JobSpecBuildInvoker_(Host_->GetJobSpecBuildPoolInvoker())
    , RowBuffer_(New<TRowBuffer>(TRowBufferTag(), Config_->ControllerRowBufferChunkSize))
    , InputManager_(New<TInputManager>(this, Logger))
    , DataFlowGraph_(New<TDataFlowGraph>(Logger))
    , LivePreviews_(std::make_shared<TLivePreviewMap>())
    , PoolTreeControllerSettingsMap_(operation->PoolTreeControllerSettingsMap())
    , Spec_(std::move(spec))
    , Options_(std::move(options))
    , SpecManager_(New<TSpecManager>(this, Spec_, Logger))
    , CachedRunningJobs_(
        Config_->CachedRunningJobsUpdatePeriod,
        BIND(&TOperationControllerBase::DoBuildJobsYson, Unretained(this)))
    , SuspiciousJobsYsonUpdater_(New<TPeriodicExecutor>(
        GetCancelableInvoker(),
        BIND(&TThis::UpdateSuspiciousJobsYson, MakeWeak(this)),
        Config_->SuspiciousJobs->UpdatePeriod))
    , RunningJobStatisticsUpdateExecutor_(New<TPeriodicExecutor>(
        GetCancelableInvoker(),
        BIND(&TThis::UpdateAggregatedRunningJobStatistics, MakeWeak(this)),
        Config_->RunningJobStatisticsUpdatePeriod))
    , CachedJobMetricsReportPeriodCpuDuration_(Config_->JobMetricsReportPeriod)
    , ScheduleAllocationStatistics_(New<TScheduleAllocationStatistics>(Config_->ScheduleAllocationStatisticsMovingAverageWindowSize))
    , CheckTimeLimitExecutor_(New<TPeriodicExecutor>(
        GetCancelableInvoker(),
        BIND(&TThis::CheckTimeLimit, MakeWeak(this)),
        Config_->OperationTimeLimitCheckPeriod))
    , ExecNodesCheckExecutor_(New<TPeriodicExecutor>(
        GetCancelableInvoker(),
        BIND(&TThis::CheckAvailableExecNodes, MakeWeak(this)),
        Config_->AvailableExecNodesCheckPeriod))
    , AlertManager_(CreateAlertManager(this))
    , MinNeededResourcesSanityCheckExecutor_(New<TPeriodicExecutor>(
        GetCancelableInvoker(),
        BIND(&TThis::CheckMinNeededResourcesSanity, MakeWeak(this)),
        Config_->ResourceDemandSanityCheckPeriod))
    , PeakMemoryUsageUpdateExecutor_(New<TPeriodicExecutor>(
        GetCancelableInvoker(),
        BIND(&TThis::UpdatePeakMemoryUsage, MakeWeak(this)),
        Config_->MemoryWatchdog->MemoryUsageCheckPeriod))
    , ExecNodesUpdateExecutor_(New<TPeriodicExecutor>(
        Host_->GetExecNodesUpdateInvoker(),
        BIND(&TThis::UpdateExecNodes, MakeWeak(this)),
        Config_->ControllerExecNodeInfoUpdatePeriod))
    , EventLogConsumer_(Host_->GetEventLogWriter()->CreateConsumer())
    , LogProgressBackoff_(DurationToCpuDuration(Config_->OperationLogProgressBackoff))
    , ProgressBuildExecutor_(New<TPeriodicExecutor>(
        GetCancelableInvoker(),
        BIND(&TThis::BuildAndSaveProgress, MakeWeak(this)),
        Config_->OperationBuildProgressPeriod))
    , CheckTentativeTreeEligibilityExecutor_(New<TPeriodicExecutor>(
        GetCancelableInvoker(),
        BIND(&TThis::CheckTentativeTreeEligibility, MakeWeak(this)),
        Config_->CheckTentativeTreeEligibilityPeriod))
    , MediumDirectory_(Host_->GetMediumDirectory())
    , ExperimentAssignments_(operation->ExperimentAssignments())
    , UpdateAccountResourceUsageLeasesExecutor_(New<TPeriodicExecutor>(
        GetCancelableInvoker(),
        BIND(&TThis::UpdateAccountResourceUsageLeases, MakeWeak(this)),
        Config_->UpdateAccountResourceUsageLeasesPeriod))
    , TotalJobCounter_(New<TProgressCounter>())
    , TestingAllocationSize_(Spec_->TestingOperationOptions->AllocationSize.value_or(0))
    , AllocationReleaseDelay_(Spec_->TestingOperationOptions->AllocationReleaseDelay)
    , FastIntermediateMediumLimit_(std::min(
        Spec_->FastIntermediateMediumLimit,
        Config_->FastIntermediateMediumLimit))
    , SendRunningAllocationTimeStatisticsUpdatesExecutor_(New<TPeriodicExecutor>(
        GetCancelableInvoker(EOperationControllerQueue::JobEvents),
        BIND_NO_PROPAGATE(&TThis::SendRunningAllocationTimeStatisticsUpdates, MakeWeak(this)),
        Config_->RunningAllocationTimeStatisticsUpdatesSendPeriod))
    , JobAbortsUntilOperationFailure_(Config_->MaxJobAbortsUntilOperationFailure)
    , UsedMonitoringDescriptorCount_(
        ControllerAgentProfiler()
            .WithTag("user_name", AuthenticatedUser_)
            .Counter("/user_job_monitoring/used_descriptors"))
    , FinalSchedulingTagFilter_(GetFinalSchedulingTagFilter(Spec_->SchedulingTagFilter, PoolTreeControllerSettingsMap_))
{
    // Attach user transaction if any. Don't ping it.
    TTransactionAttachOptions userAttachOptions;
    userAttachOptions.Ping = false;
    userAttachOptions.PingAncestors = false;
    UserTransaction_ = UserTransactionId_
        ? Host_->GetClient()->AttachTransaction(UserTransactionId_, userAttachOptions)
        : nullptr;

    for (const auto& reason : TEnumTraits<EScheduleFailReason>::GetDomainValues()) {
        ExternalScheduleAllocationFailureCounts_[reason] = 0;
    }

    SuitableExecNodeDescriptors_ = Host_->GetExecNodeDescriptors(FinalSchedulingTagFilter_, /*onlineOnly*/ false);
    OnlineSuitableExecNodeDescriptors_ = Host_->GetExecNodeDescriptors(FinalSchedulingTagFilter_, /*onlineOnly*/ true);

    YT_TLOG_INFO("Operation controller instantiated")
        .With("OperationType", OperationType_)
        .With("Address", static_cast<void*>(this));

    YT_TLOG_DEBUG("Set fast intermediate medium limit")
        .With("ConfigLimit", Config_->FastIntermediateMediumLimit)
        .With("SpecLimit", Spec_->FastIntermediateMediumLimit)
        .With("EffectiveLimit", GetFastIntermediateMediumLimit());
}

void TOperationControllerBase::BuildMemoryUsageYson(TFluentAny fluent) const
{
    fluent
        .Value(GetMemoryUsage());
}

void TOperationControllerBase::BuildStateYson(TFluentAny fluent) const
{
    fluent
        .Value(State_.load());
}

void TOperationControllerBase::BuildTestingState(TFluentAny fluent) const
{
    fluent
        .BeginMap()
            .DoIf(Config_->TestingOptions->EnableCypressSleepState, [&] (TFluentMap fluent) {
                fluent.Item("commit_sleep_started").Value(CommitSleepStarted_);
            })
            .Item("dynamic_spec").Value(SpecManager_->GetSpec())
        .EndMap();
}

const TProgressCounterPtr& TOperationControllerBase::GetTotalJobCounter() const
{
    return TotalJobCounter_;
}

const TScheduleAllocationStatisticsPtr& TOperationControllerBase::GetScheduleAllocationStatistics() const
{
    return ScheduleAllocationStatistics_;
}

const TAggregatedJobStatistics& TOperationControllerBase::GetAggregatedFinishedJobStatistics() const
{
    return AggregatedFinishedJobStatistics_;
}

const TAggregatedJobStatistics& TOperationControllerBase::GetAggregatedRunningJobStatistics() const
{
    return AggregatedRunningJobStatistics_;
}

int TOperationControllerBase::GetHighJobThreadCountAlertFingerprint() const
{
    // The map only grows (entries are added in UpdateHighThreadCountJob, cleared in UpdateConfig
    // when the formula changes). Its size uniquely identifies the current alert state.
    return static_cast<int>(HighThreadCountJobPerTask_.size());
}

TError TOperationControllerBase::BuildHighJobThreadCountAlert() const
{
    if (Config_->MaxJobThreadCountFormula.IsEmpty() || HighThreadCountJobPerTask_.empty()) {
        return TError{};
    }

    std::vector<TError> errors;
    errors.reserve(HighThreadCountJobPerTask_.size());
    for (const auto& [taskName, info] : HighThreadCountJobPerTask_) {
        errors.push_back(
            TError("Jobs exceed thread count limit")
                .With("thread_count", info.ThreadCount)
                .With("threshold", info.Threshold)
                .With("job_id", info.JobId)
                .With("task", taskName));
    }

    return TError("Some jobs have too many threads").With(std::move(errors));
}

std::unique_ptr<IHistogram> TOperationControllerBase::ComputeFinalPartitionSizeHistogram() const
{
    return nullptr;
}

// Resource management.
TExtendedJobResources TOperationControllerBase::GetAutoMergeResources(
    const TChunkStripeStatisticsVector& statistics) const
{
    TExtendedJobResources result;
    result.SetUserSlots(1);
    result.SetCpu(1);
    // TODO(max42): this way to estimate memory of an auto-merge job is wrong as it considers each
    // auto-merge task writing to all output tables.
    auto jobProxyMemory = GetFinalIOMemorySize(
        Spec_->AutoMerge->JobIO,
        /*useEstimatedBufferSize*/ true,
        AggregateStatistics(statistics));
    auto jobProxyMemoryWithFixedWriteBufferSize = GetFinalIOMemorySize(
        Spec_->AutoMerge->JobIO,
        /*useEstimatedBufferSize*/ false,
        AggregateStatistics(statistics));

    result.SetJobProxyMemory(jobProxyMemory);
    result.SetJobProxyMemoryWithFixedWriteBufferSize(jobProxyMemoryWithFixedWriteBufferSize);

    return result;
}

void TOperationControllerBase::SleepInInitialize()
{
    if (auto delay = Spec_->TestingOperationOptions->DelayInsideInitialize) {
        TDelayedExecutor::WaitForDuration(*delay);
    }
}

std::vector<TTestAllocationGuard> TOperationControllerBase::TestHeap() const
{
    if (Spec_->TestingOperationOptions->AllocationSize.value_or(0) <= 0) {
        return {};
    }

    auto Logger = ControllerLogger;

    constexpr i64 AllocationPartSize = 1_MB;

    std::vector<TTestAllocationGuard> testHeap;

    std::function incrementer = [
        this,
        this_ = MakeStrong(this),
        Logger = Logger
    ] {
        i64 size = TestingAllocationSize_.fetch_add(AllocationPartSize);
        YT_TLOG_DEBUG("Testing allocation size was incremented")
            .With("Size", size + AllocationPartSize);
    };

    std::function decrementer = [
        this,
        this_ = MakeStrong(this),
        Logger = Logger
    ] {
        i64 size = TestingAllocationSize_.fetch_sub(AllocationPartSize);
        YT_TLOG_DEBUG("Testing allocation size was decremented")
            .With("Size", size - AllocationPartSize);
    };

    while (TestingAllocationSize_ > 0) {
        testHeap.emplace_back(
            AllocationPartSize,
            decrementer,
            incrementer,
            AllocationReleaseDelay_.value_or(TDuration::Zero()),
            GetInvoker());
    }

    YT_TLOG_DEBUG("Test heap allocation is finished")
        .With("MemoryUsage", GetMemoryUsage());
    return testHeap;
}

void TOperationControllerBase::InitializeClients()
{
    Client_ = Host_
        ->GetClient()
        ->GetNativeConnection()
        ->CreateNativeClient(NNative::TClientOptions::FromUser(AuthenticatedUser_));
    InputClient_ = Client_;
    OutputClient_ = Client_;

    SchedulerClient_ = Host_
        ->GetClient()
        ->GetNativeConnection()
        ->CreateNativeClient(NNative::TClientOptions::FromUser(SchedulerUserName));

    // TODO(coteeq): SchedulerInputClient may seem unexpected since we now can have
    //               client from another cluster (or even many different clusters).
    //               For now, InputManager will extract `scheduler` username from
    //               this client and will create an appropriate client.
    //               Todo: get rid (or document) of this distinction and make
    //               InputManager create a client from SchedulerUserName directly.
    SchedulerInputClient_ = SchedulerClient_;
    SchedulerOutputClient_ = SchedulerClient_;

    InputManager_->InitializeClients(InputClient_);
}

void TOperationControllerBase::InitializeClusterResolver()
{
    ClusterResolver_ = WaitFor(CreateClusterResolver(InputClient_))
        .ValueOrThrow();
}

void TOperationControllerBase::InitializeInputTransactions()
{
    // COMPAT(coteeq): Correct reviving from snapshot relies on order of this vector.
    std::vector<TRichYPath> filesAndTables = GetInputTablePaths();

    for (const auto& userJobSpec : GetUserJobSpecs()) {
        for (const auto& path : userJobSpec->FilePaths) {
            filesAndTables.push_back(path);
        }

        auto layerPaths = GetAllUniqueLayerPaths(userJobSpec);
        for (const auto& path : layerPaths) {
            filesAndTables.push_back(path);
        }

        if (userJobSpec->EnableGpuCheck) {
            for (const auto& path : Options_->GpuCheck->LayerPaths) {
                filesAndTables.push_back(path);
            }
        }
    }

    InputTransactions_ = New<TInputTransactionManager>(
        InputClient_,
        ClusterResolver_,
        OperationId_,
        filesAndTables,
        HasDiskRequestsWithSpecifiedAccount() || TLayerJobExperiment::IsEnabled(Spec_, GetUserJobSpecs()),
        GetInputTransactionParentId(),
        AuthenticatedUser_,
        Config_,
        Logger);
}

IAttributeDictionaryPtr TOperationControllerBase::CreateTransactionAttributes(ETransactionType transactionType) const
{
    return BuildAttributeDictionaryFluently()
        .Item("title").Value(
            Format("Scheduler %Qlv transaction for operation %v",
                transactionType,
                OperationId_))
        .Item("operation_id").Value(OperationId_)
        .OptionalItem("operation_title", Spec_->Title)
        .Item("operation_type").Value(GetOperationType())
        .Finish();
}

TOperationControllerInitializeResult TOperationControllerBase::InitializeReviving(
    const TControllerTransactionIds& transactions,
    INodePtr cumulativeSpecPatch)
{
    YT_TLOG_INFO("Initializing operation for revive");

    InitializeClients();
    InitializeClusterResolver();
    InitializeInputTransactions();

    SpecManager_->InitializeReviving(std::move(cumulativeSpecPatch));

    auto attachTransaction = [&] (TTransactionId transactionId, const NNative::IClientPtr& client, bool ping) -> ITransactionPtr {
        if (!transactionId) {
            return nullptr;
        }

        try {
            return AttachTransaction(transactionId, client, ping);
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Error attaching operation transaction")
                .With("OperationId", OperationId_)
                .With("TransactionId", transactionId)
                .With(ex);
            return nullptr;
        }
    };

    auto outputTransaction = attachTransaction(transactions.OutputId, OutputClient_, /*ping*/ true);
    auto debugTransaction = attachTransaction(transactions.DebugId, Client_, /*ping*/ true);
    // NB: Async and completion transactions are never reused and thus are not pinged.
    auto asyncTransaction = attachTransaction(transactions.AsyncId, Client_, /*ping*/ false);
    // NB: Unlike the async transaction, this one is reused across revivals and thus is pinged.
    auto journalNbdTransaction = attachTransaction(transactions.JournalNbdId, Client_, /*ping*/ true);
    auto outputCompletionTransaction = attachTransaction(transactions.OutputCompletionId, OutputClient_, /*ping*/ false);
    auto debugCompletionTransaction = attachTransaction(transactions.DebugCompletionId, Client_, /*ping*/ false);

    auto inputReviveResult = WaitFor(InputTransactions_->Revive(transactions));
    if (!inputReviveResult.IsOK()) {
        CleanStart_ = true;
        YT_TLOG_INFO("Could not reuse input transactions, will use clean start")
            .With(inputReviveResult);
    }

    // Check transactions.
    {
        std::vector<std::pair<ITransactionPtr, TFuture<void>>> asyncCheckResults;

        THashSet<ITransactionPtr> checkedTransactions;
        auto checkTransaction = [&] (
            const ITransactionPtr& transaction,
            ETransactionType transactionType,
            TTransactionId transactionId)
        {
            if (!transaction) {
                CleanStart_ = true;
                YT_TLOG_INFO("Operation transaction is missing, will use clean start")
                    .With("TransactionType", transactionType)
                    .With("TransactionId", transactionId);
                return;
            }

            if (checkedTransactions.emplace(transaction).second) {
                asyncCheckResults.emplace_back(transaction, transaction->Ping());
            }
        };

        // NB: Async transaction is not checked.
        if (IsTransactionNeeded(ETransactionType::Output)) {
            checkTransaction(outputTransaction, ETransactionType::Output, transactions.OutputId);
        }
        if (IsTransactionNeeded(ETransactionType::Debug)) {
            checkTransaction(debugTransaction, ETransactionType::Debug, transactions.DebugId);
        }
        // Options may have changed since clean start; follow what the operation was started with.
        if (transactions.JournalNbdId) {
            checkTransaction(journalNbdTransaction, ETransactionType::JournalNbd, transactions.JournalNbdId);
        }

        for (const auto& [transaction, asyncCheckResult] : asyncCheckResults) {
            auto error = WaitFor(asyncCheckResult);
            if (!error.IsOK()) {
                CleanStart_ = true;
                YT_TLOG_INFO("Error renewing operation transaction, will use clean start")
                    .With("TransactionId", transaction->GetId())
                    .With(error);
            }
        }
    }

    // Downloading snapshot.
    if (!CleanStart_) {
        auto snapshotOrError = WaitFor(Host_->DownloadSnapshot());
        if (!snapshotOrError.IsOK()) {
            YT_TLOG_INFO("Failed to download snapshot, will use clean start")
                .With(snapshotOrError);
            CleanStart_ = true;
        } else {
            YT_TLOG_INFO("Snapshot successfully downloaded");
            Snapshot_ = snapshotOrError.Value();
            if (Snapshot_.Blocks.empty()) {
                YT_TLOG_WARNING("Snapshot is empty, will use clean start");
                CleanStart_ = true;
            }
        }
    }

    // Abort transactions if needed.
    {
        std::vector<TFuture<void>> asyncResults;

        THashSet<ITransactionPtr> abortedTransactions;
        auto scheduleAbort = [&] (const ITransactionPtr& transaction, const NNative::IClientPtr& client) {
            if (transaction && abortedTransactions.emplace(transaction).second) {
                // Transaction object may be in incorrect state, we need to abort using only transaction id.
                asyncResults.push_back(AttachTransaction(transaction->GetId(), client)->Abort());
            }
        };

        scheduleAbort(asyncTransaction, Client_);
        scheduleAbort(outputCompletionTransaction, OutputClient_);
        scheduleAbort(debugCompletionTransaction, Client_);

        if (CleanStart_) {
            YT_TLOG_INFO("Aborting operation transactions");
            // NB: Don't touch user transaction.
            scheduleAbort(outputTransaction, OutputClient_);
            scheduleAbort(debugTransaction, Client_);
            scheduleAbort(journalNbdTransaction, Client_);
            asyncResults.push_back(AbortInputTransactions());
        } else {
            YT_TLOG_INFO("Reusing operation transactions");
            DebugTransaction_ = debugTransaction;
            {
                auto guard = Guard(OutputTransactionLock_);
                OutputTransaction_ = outputTransaction;
            }
            AsyncTransaction_ = WaitFor(StartTransaction(ETransactionType::Async, Client_))
                .ValueOrThrow();
            JournalNbdTransaction_ = journalNbdTransaction;
        }

        WaitFor(AllSucceeded(asyncResults))
            .ThrowOnError();
    }

    if (CleanStart_) {
        if (HasJobUniquenessRequirements()) {
            THROW_ERROR_EXCEPTION(
                NScheduler::EErrorCode::OperationFailedOnJobRestart,
                "Cannot use clean restart when option \"fail_on_job_restart\" is set in operation spec or user job spec")
                .With("reason", EFailOnJobRestartReason::RevivalWithCleanStart);
        }

        YT_TLOG_INFO("Using clean start instead of revive");

        Snapshot_ = TOperationSnapshot();
        Y_UNUSED(WaitFor(Host_->RemoveSnapshot()));

        StartTransactions();
        InitializeStructures();

        LockInputs();
    }

    InitUnrecognizedSpec();

    WaitFor(Host_->UpdateInitializedOperationNode(CleanStart_))
        .ThrowOnError();

    SleepInInitialize();

    YT_TLOG_INFO("Operation initialized");

    TOperationControllerInitializeResult result;
    FillInitializeResult(&result);
    return result;
}

void TOperationControllerBase::ValidateCollectiveOptions() const
{
    if (PoolTreeControllerSettingsMap_.size() > 1) {
        for (const auto& userJobSpec : GetUserJobSpecs()) {
            if (userJobSpec->CollectiveOptions && userJobSpec->CollectiveOptions->Size > 1) {
                THROW_ERROR_EXCEPTION("Cannot combine offloading pool trees and collective_options")
                    .With("task_title", userJobSpec->TaskTitle);
            }
        }
    }
}

void TOperationControllerBase::ValidateSecureVault() const
{
    if (!SecureVault_) {
        return;
    }
    i64 length = ConvertToYsonString(SecureVault_, EYsonFormat::Text).AsStringBuf().size();
    YT_TLOG_DEBUG("Operation secure vault size detected")
        .With("Size", length);
    if (length > Config_->SecureVaultLengthLimit) {
        THROW_ERROR_EXCEPTION("Secure vault YSON text representation is too long")
            .With("length", length)
            .With("length_limit", Config_->SecureVaultLengthLimit);
    }
}

void TOperationControllerBase::ValidateInputTablePaths() const
{ }

void TOperationControllerBase::ValidateOutputTablePaths() const
{
    for (const auto& path : GetOutputTablePaths()) {
        if (auto clusterName = ClusterResolver_->GetClusterName(path); !IsLocal(clusterName)) {
            auto localClusterName = ClusterResolver_->GetLocalClusterName();
            THROW_ERROR_EXCEPTION("Output table must be on the same cluster as operation")
                .With("table_cluster_name", path.GetCluster())
                .With("operation_cluster_name", localClusterName);
        }
    }
}

TOperationControllerInitializeResult TOperationControllerBase::InitializeClean()
{
    YT_TLOG_INFO("Initializing operation for clean start")
        .With("Title", Spec_->Title);

    auto initializeAction = BIND([this_ = MakeStrong(this), this] {
        ValidateCollectiveOptions();
        ValidateSecureVault();
        InitializeClients();
        InitializeClusterResolver();
        ValidateInputTablePaths();
        ValidateOutputTablePaths();
        InitializeInputTransactions();
        StartTransactions();
        InitializeStructures();
        LockInputs();
    });

    SleepInInitialize();

    auto initializeFuture = initializeAction
        .AsyncVia(GetCancelableInvoker())
        .Run()
        .WithTimeout(Config_->OperationInitializationTimeout);

    WaitFor(initializeFuture)
        .ThrowOnError();

    InitUnrecognizedSpec();

    WaitFor(Host_->UpdateInitializedOperationNode(/*isCleanOperationStart*/ true))
        .ThrowOnError();

    YT_TLOG_INFO("Operation initialized");

    TOperationControllerInitializeResult result;
    FillInitializeResult(&result);
    return result;
}

bool TOperationControllerBase::HasUserJobFilesOrLayers() const
{
    // A probing layer requires a job with file paths, which InitializeStructures registers in UserJobFiles_.
    return std::ranges::any_of(
        UserJobFiles_ | std::views::values,
        [] (const auto& files) { return !files.empty(); });
}

void TOperationControllerBase::InitOutputTables()
{
    RegisterOutputTables(GetOutputTablePaths());
}

const IPersistentChunkPoolInputPtr& TOperationControllerBase::GetSink()
{
    return Sink_;
}

void TOperationControllerBase::ValidateAccountPermission(const std::string& account, EPermission permission) const
{
    auto user = AuthenticatedUser_;

    const auto& client = Host_->GetClient();
    auto asyncResult = client->CheckPermission(
        user,
        GetAccountPath(account),
        permission);
    auto result = WaitFor(asyncResult)
        .ValueOrThrow();

    if (result.Action == ESecurityAction::Deny) {
        THROW_ERROR_EXCEPTION("User %Qv has been denied %Qlv access to intermediate account %Qv",
            user,
            permission,
            account);
    }
}

void TOperationControllerBase::ValidateMediumPermission(const std::string& medium, EPermission permission) const
{
    auto user = AuthenticatedUser_;

    const auto& client = Host_->GetClient();
    auto asyncResult = client->CheckPermission(
        user,
        GetMediumPath(medium),
        permission);
    auto result = WaitFor(asyncResult)
        .ValueOrThrow();

    if (result.Action == ESecurityAction::Deny) {
        THROW_ERROR_EXCEPTION("User %Qv has been denied %Qlv access to medium %Qv",
            user,
            permission,
            medium);
    }
}

void TOperationControllerBase::InitializeStructures()
{
    InputManager_->InitializeStructures(InputClient_, InputTransactions_, ClusterResolver_);

    DataFlowGraph_->SetNodeDirectory(OutputNodeDirectory_);
    DataFlowGraph_->Initialize();

    InitializeOrchid();

    InitOutputTables();

    if (auto stderrTablePath = GetStderrTablePath()) {
        StderrTable_ = New<TOutputTable>(*stderrTablePath, EOutputTableType::Stderr);
        DataFlowGraph_->RegisterVertex(TDataFlowGraph::StderrDescriptor);
    }

    if (auto coreTablePath = GetCoreTablePath()) {
        CoreTable_ = New<TOutputTable>(*coreTablePath, EOutputTableType::Core);
        DataFlowGraph_->RegisterVertex(TDataFlowGraph::CoreDescriptor);
    }

    InitUpdatingTables();

    for (const auto& userJobSpec : GetUserJobSpecs()) {
        auto& journalNbdSpecs = JournalNbdSpecs_[userJobSpec];
        if (IsJournalNbdEnabled()) {
            ValidateJournalNbdDiskRequests(userJobSpec);

            const auto& journalNbdOptions = Options_->UserJob->JournalNbd;
            for (const auto& [volumeName, volume] : userJobSpec->Volumes) {
                if (!volume->DiskRequest) {
                    continue;
                }

                if (auto nbdDiskRequest = volume->DiskRequest->TryGetConcrete<TNbdDiskRequest>()) {
                    journalNbdSpecs[volumeName] = ResolveJournalNbdSpec(journalNbdOptions, nbdDiskRequest);
                }
            }
        }

        auto& files = UserJobFiles_[userJobSpec];

        // Add regular files.
        for (const auto& path : userJobSpec->FilePaths) {
            if (auto filename = path.GetFileName(); filename && filename->contains('\0')) {
                THROW_ERROR_EXCEPTION("File name must not contain NUL byte")
                    .With("file_name", *filename);
            }

            files.emplace_back(
                path,
                InputTransactions_->GetTransactionIdForObject(path),
                /*layer*/ false);
        }

        // Add layer files.
        for (const auto& path : GetAllUniqueLayerPaths(userJobSpec)) {
            files.emplace_back(
                path,
                InputTransactions_->GetTransactionIdForObject(path),
                /*layer*/ true);
        }

        // Add gpu check layers.
        if (userJobSpec->EnableGpuCheck) {
            for (const auto& path : Options_->GpuCheck->LayerPaths) {
                auto& file = files.emplace_back(
                    path,
                    InputTransactions_->GetTransactionIdForObject(path),
                    /*layer*/ true);
                file.GpuCheck = true;
            }
        }

        if (userJobSpec->CpuLimit < Options_->MinCpuLimit) {
            SetOperationAlert(
                EOperationAlertType::SpecifiedCpuLimitIsTooSmall,
                TError("Specified CPU limit is too small: %v < %v",
                    userJobSpec->CpuLimit,
                    Options_->MinCpuLimit));
        }
    }

    if (TLayerJobExperiment::IsEnabled(Spec_, GetUserJobSpecs())) {
        auto path = TRichYPath(*Spec_->JobExperiment->BaseLayerPath);
        if (path.GetTransactionId()) {
            THROW_ERROR_EXCEPTION("Transaction id is not supported for \"probing_base_layer_path\"");
        }
        BaseLayer_ = TUserFile(path, InputTransactions_->GetLocalInputTransactionId(), true);
    }

    auto maxInputTableCount = std::min(Config_->MaxInputTableCount, Options_->MaxInputTableCount);
    if (std::ssize(InputManager_->GetInputTables()) > maxInputTableCount) {
        THROW_ERROR_EXCEPTION(
            "Too many input tables: maximum allowed %v, actual %v",
            maxInputTableCount,
            InputManager_->GetInputTables().size());
    }

    if (std::ssize(OutputTables_) > Config_->MaxOutputTableCount) {
        THROW_ERROR_EXCEPTION(
            "Too many output tables: maximum allowed %v, actual %v",
            Config_->MaxOutputTableCount,
            OutputTables_.size());
    }

    InitAccountResourceUsageLeases();

    DoInitialize();
}

void TOperationControllerBase::InitUnrecognizedSpec()
{
    UnrecognizedSpec_ = GetTypedSpec()->GetRecursiveUnrecognized();
}

void TOperationControllerBase::FillInitializeResult(TOperationControllerInitializeResult* result)
{
    result->Attributes.BriefSpec = BuildYsonStringFluently<EYsonType::MapFragment>()
        .Do(BIND(&TOperationControllerBase::BuildBriefSpec, Unretained(this)))
        .Finish();
    result->Attributes.FullSpec = ConvertToYsonString(Spec_);
    result->Attributes.UnrecognizedSpec = ConvertToYsonString(UnrecognizedSpec_);
    result->TransactionIds = GetTransactionIds();
    result->EraseOffloadingTrees = NeedEraseOffloadingTrees();
}

bool TOperationControllerBase::NeedEraseOffloadingTrees() const
{
    bool hasJobsAllowedForOffloading = false;
    auto userJobSpecs = GetUserJobSpecs();
    for (const auto& userJobSpec : userJobSpecs) {
        if (!userJobSpec->NetworkProject || Config_->NetworkProjectsAllowedForOffloading.contains(*userJobSpec->NetworkProject)) {
            hasJobsAllowedForOffloading = true;
        }
    }
    return !userJobSpecs.empty() && !hasJobsAllowedForOffloading;
}

void TOperationControllerBase::ValidateIntermediateDataAccess(const std::string& user, EPermission permission) const
{
    // Permission for IntermediateData can be only Read.
    YT_VERIFY(permission == EPermission::Read);
    Host_->ValidateOperationAccess(user, EPermissionSet(permission));
}

void TOperationControllerBase::InitUpdatingTables()
{
    UpdatingTables_ = OutputTables_;

    if (StderrTable_) {
        UpdatingTables_.emplace_back(StderrTable_);
    }

    if (CoreTable_) {
        UpdatingTables_.emplace_back(CoreTable_);
    }
}

void TOperationControllerBase::InitializeOrchid()
{
    YT_TLOG_DEBUG("Initializing orchid");

    using TLivePreviewMapService = NYTree::TCollectionBoundMapService<TLivePreviewMap>;
    LivePreviewService_ = New<TLivePreviewMapService>(std::weak_ptr<TLivePreviewMap>(LivePreviews_));

    auto createService = [&] (auto fluentMethod, const std::string& key) {
        return IYPathService::FromProducer(BIND(
            [
                =,
                this,
                weakThis = MakeWeak(this),
                fluentMethod = std::move(fluentMethod)
            ] (IYsonConsumer* consumer) {
                auto this_ = weakThis.Lock();
                if (!this_) {
                    THROW_ERROR_EXCEPTION(NYTree::EErrorCode::ResolveError, "Operation controller was destroyed");
                }

                YT_TLOG_DEBUG("Handling orchid request in controller")
                    .With("Key", key);

                BuildYsonFluently(consumer)
                    .Do(fluentMethod);
            }),
            Config_->ControllerStaticOrchidUpdatePeriod);
    };

    // Methods like BuildProgress, BuildBriefProgress and buildJobsYson build map fragment,
    // so we have to enclose them with a map in order to pass into createService helper.
    // TODO(max42): get rid of this when GetOperationInfo is not stopping us from changing Build* signatures any more.
    auto wrapWithMap = [=] (auto fluentMethod) {
        return [=, fluentMethod = std::move(fluentMethod)] (TFluentAny fluent) {
            fluent
                .BeginMap()
                    .Do(fluentMethod)
                .EndMap();
        };
    };

    auto createServiceWithInvoker = [&] (auto fluentMethod, const std::string& key) -> IYPathServicePtr {
        return createService(std::move(fluentMethod), key)
            ->Via(InvokerPool_->GetInvoker(EOperationControllerQueue::Default));
    };

    auto createMapServiceWithInvoker = [&] (auto fluentMethod, const std::string& key) -> IYPathServicePtr {
        return createServiceWithInvoker(wrapWithMap(std::move(fluentMethod)), key);
    };

    // NB: We may safely pass unretained this below as all the callbacks are wrapped with a createService helper
    // that takes care on checking the controller presence and properly replying in case it is already destroyed.
    auto service = CreateCompositeMapService()
        ->AddChild(
            "progress",
            createMapServiceWithInvoker(BIND(&TOperationControllerBase::BuildProgress, Unretained(this)), "progress"))
        ->AddChild(
            "brief_progress",
            createMapServiceWithInvoker(BIND(&TOperationControllerBase::BuildBriefProgress, Unretained(this)), "brief_progress"))
        ->AddChild(
            "running_jobs",
            createMapServiceWithInvoker(BIND(&TOperationControllerBase::BuildJobsYson, Unretained(this)), "running_jobs"))
        ->AddChild(
            "retained_finished_jobs",
            createMapServiceWithInvoker(BIND(&TOperationControllerBase::BuildRetainedFinishedJobsYson, Unretained(this)), "retained_finished_jobs"))
        ->AddChild(
            "unavailable_input_chunks",
            createServiceWithInvoker(BIND(&TInputManager::BuildUnavailableInputChunksYson, InputManager_), "unavailable_input_chunks"))
        ->AddChild(
            "memory_usage",
            createService(BIND(&TOperationControllerBase::BuildMemoryUsageYson, Unretained(this)), "memory_usage"))
        ->AddChild(
            "state",
            createService(BIND(&TOperationControllerBase::BuildStateYson, Unretained(this)), "state"))
        ->AddChild(
            "controller",
            createMapServiceWithInvoker(BIND(&TOperationControllerBase::BuildControllerInfoYson, Unretained(this)), "controller"))
        ->AddChild(
            "data_flow_graph",
            DataFlowGraph_->GetService()
                ->WithPermissionValidator(BIND(&TOperationControllerBase::ValidateIntermediateDataAccess, MakeWeak(this))))
        ->AddChild(
            "live_previews",
            LivePreviewService_
                ->WithPermissionValidator(BIND(&TOperationControllerBase::ValidateIntermediateDataAccess, MakeWeak(this))))
        ->AddChild(
            "testing",
            createService(BIND(&TOperationControllerBase::BuildTestingState, Unretained(this)), "testing"));
    service->SetOpaque(false);
    Orchid_.Store(service
        ->Via(InvokerPool_->GetInvoker(EOperationControllerQueue::Default)));

    YT_TLOG_DEBUG("Orchid initialized");
}

void TOperationControllerBase::DoInitialize()
{ }

void TOperationControllerBase::LockInputs()
{
    // TODO(max42): why is this done during initialization?
    // Consider moving this call to preparation phase.
    PrepareInputTables();
    InputManager_->LockInputTables();
    LockUserFiles();
}

void TOperationControllerBase::SleepInPrepare()
{
    auto delay = Spec_->TestingOperationOptions->DelayInsidePrepare;
    if (delay) {
        TDelayedExecutor::WaitForDuration(*delay);
    }
}

void TOperationControllerBase::CreateOutputTables(
    const NNative::IClientPtr& client,
    const std::vector<TUserObject*>& tables,
    TTransactionId defaultTransactionId,
    EOutputTableType outputTableType,
    EObjectType desiredType)
{
    auto proxy = CreateObjectServiceWriteProxy(client);
    auto batchReq = proxy.ExecuteBatch();

    for (const auto& table: tables) {
        bool skipTable = false;
        std::optional<IAttributeDictionaryPtr> maybeAttributes;

        Visit(
            table->Path.GetCreate(),
            [&] (bool create) {
                if (!create) {
                    skipTable = true;
                }
            },
            [&] (const IAttributeDictionaryPtr& attributes) {
                maybeAttributes = attributes;
            });

        if (skipTable) {
            continue;
        }

        auto req = TCypressYPathProxy::Create(table->Path.GetPath());
        req->set_ignore_existing(true);
        req->set_type(ToProto(desiredType));
        if (maybeAttributes.has_value()) {
            ToProto(req->mutable_node_attributes(), **maybeAttributes);
        }

        NCypressClient::SetTransactionId(req, table->TransactionId.value_or(defaultTransactionId));
        GenerateMutationId(req);

        batchReq->AddRequest(req);
    }

    YT_TLOG_DEBUG("Creating output tables")
        .With("TableCount", batchReq->GetSize())
        .With("OutputTableType", outputTableType);

    auto batchRspOrError = WaitFor(batchReq->Invoke());
    THROW_ERROR_EXCEPTION_IF_FAILED(GetCumulativeError(batchRspOrError), "Error creating output tables");
}

TOperationControllerPrepareResult TOperationControllerBase::SafePrepare()
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    SleepInPrepare();

    if (Spec_->JobTestingOptions && Spec_->JobTestingOptions->FindChild("events_on_fs") && !Config_->TestingOptions->EnableEventsOnFs) {
        THROW_ERROR_EXCEPTION("\"events_on_fs\" is not enabled");
    }

    // Testing purpose code.
    if (Config_->EnableControllerFailureSpecOption &&
        Spec_->TestingOperationOptions->ControllerFailure)
    {
        YT_VERIFY(*Spec_->TestingOperationOptions->ControllerFailure !=
            EControllerFailureType::AssertionFailureInPrepare);
    }

    InputManager_->Prepare();

    PrepareInputQuery();

    // Process files.
    if (HasUserJobFilesOrLayers()) {
        GetUserFilesAttributes();
    } else {
        YT_TLOG_INFO("Operation has no input files");
    }

    // Process output and stderr tables.
    if (!OutputTables_.empty()) {
        auto userObjectList = MakeUserObjectList(OutputTables_);
        CreateOutputTables(
            OutputClient_,
            userObjectList,
            OutputTransaction_->GetId(),
            EOutputTableType::Output,
            GetOutputTableDesiredType());
        GetUserObjectBasicAttributes(
            OutputClient_,
            userObjectList,
            OutputTransaction_->GetId(),
            Logger,
            EPermission::Write);
    } else {
        YT_TLOG_INFO("Operation has no output tables");
    }

    if (StderrTable_) {
        CreateOutputTables(
            Client_,
            {StderrTable_.Get()},
            DebugTransaction_->GetId(),
            EOutputTableType::Stderr,
            EObjectType::Table);
        GetUserObjectBasicAttributes(
            Client_,
            {StderrTable_.Get()},
            DebugTransaction_->GetId(),
            Logger,
            EPermission::Write);
    } else {
        YT_TLOG_INFO("Operation has no stderr table");
    }

    if (CoreTable_) {
        CreateOutputTables(
            Client_,
            {CoreTable_.Get()},
            DebugTransaction_->GetId(),
            EOutputTableType::Core,
            EObjectType::Table);
        GetUserObjectBasicAttributes(
            Client_,
            {CoreTable_.Get()},
            DebugTransaction_->GetId(),
            Logger,
            EPermission::Write);
    } else {
        YT_TLOG_INFO("Operation has no core table");
    }

    {
        ValidateUpdatingTablesTypes();

        {
            THashSet<TObjectId> updatingTableIds;
            for (const auto& table : UpdatingTables_) {
                if (!updatingTableIds.insert(table->ObjectId).second) {
                    THROW_ERROR_EXCEPTION("Output table %v is specified multiple times",
                        table->GetPath());
                }
            }
        }

        GetOutputTablesSchema();

        std::vector<TTableSchemaPtr> outputTableSchemas;
        outputTableSchemas.reserve(OutputTables_.size());
        std::ranges::transform(
            OutputTables_,
            std::back_inserter(outputTableSchemas),
            [] (const auto& table) { return table->Dynamic ? table->TableUploadOptions.GetUploadSchema() : nullptr; });

        PrepareOutputTables();

        for (const auto& [table, expectedSchema] : Zip(OutputTables_, outputTableSchemas)) {
            if (table->Dynamic && *expectedSchema != *table->TableUploadOptions.GetUploadSchema()) {
                // XXX(namorniradnug) Maybe use YT_LOG_ALERT here?
                THROW_ERROR_EXCEPTION(
                    "Schema of output dynamic table %v unexpectedly changed during preparation phase. "
                    "Please send the link to the operation to yt-admin@",
                    table->Path)
                    .With("original_schema", *expectedSchema)
                    .With("upload_schema", *table->TableUploadOptions.GetUploadSchema());
            }
        }

        LockOutputTablesAndGetAttributes();
    }

    InitializeStandardStreamDescriptors();

    CustomPrepare();

    // NB: These calls must be after CustomPrepare() since some controllers may alter input table ranges
    // (e.g. TEraseController which inverts the user-provided range).
    InferInputRanges();
    InitInputStreamDirectory();

    YT_TLOG_INFO("Operation prepared");

    TOperationControllerPrepareResult result;
    FillPrepareResult(&result);
    return result;
}

TOperationControllerMaterializeResult TOperationControllerBase::SafeMaterialize()
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    TOperationControllerMaterializeResult result;

    try {
        PeakMemoryUsageUpdateExecutor_->Start();

        // NB(coteeq): Allocate new chunk lists early, so we can actually schedule the first job,
        //             when scheduler gives us one.
        PickIntermediateDataCells();
        InitChunkListPools();

        YT_TLOG_INFO("Started fetching input tables")
            .With("TableCount", InputManager_->GetInputTables().size());

        auto fetchInputTablesStatistics = InputManager_->FetchInputTables();

        YT_TLOG_INFO("Finished fetching input tables")
            .With("TotalChunkCount", fetchInputTablesStatistics.ChunkCount)
            .With("TotalExtensionSize", fetchInputTablesStatistics.ExtensionSize)
            .With("MemoryUsage", GetMemoryUsage());

        FetchUserFiles();
        ValidateUserFileSizes();

        SuppressLivePreviewIfNeeded();


        CreateLivePreviewTables();

        CollectTotals();

        InitializeJobExperiment();

        AlertManager_->StartPeriodicActivity();

        if (auto spec = DynamicPointerCast<TSimpleOperationSpecBase>(Spec_);
            spec && spec->DataWeightPerJob > spec->MaxDataWeightPerJob)
        {
            SetOperationAlert(
                EOperationAlertType::InvalidDataWeightPerJob,
                TError("\"data_weight_per_job\"  cannot be greater than \"max_data_weight_per_job\". "
                   "Please specify a \"data_weight_per_job\" value less than or equal to \"max_data_weight_per_job\". "
                   "This constraint will be strictly enforced in future releases.")
                    .With("data_weight_per_job", spec->DataWeightPerJob)
                    .With("max_data_weight_per_job", spec->MaxDataWeightPerJob));
        }

        CustomMaterialize();

        InitializeHistograms();

        InitializeSecurityTags();

        YT_TLOG_INFO("Tasks prepared")
            .With("RowBufferCapacity", RowBuffer_->GetCapacity());

        if (IsCompleted()) {
            // Possible reasons:
            // - All input chunks are unavailable && Strategy == Skip
            // - Merge decided to teleport all input chunks
            // - Anything else?
            YT_TLOG_INFO("No jobs needed");
            OnOperationCompleted(/*interrupted*/ false);
            return result;
        }

        UpdateAllTasks();

        if (Config_->TestingOptions->EnableSnapshotCycleAfterMaterialization) {
            TStdStringStream stringStream;
            SaveSnapshot(&stringStream);
            TOperationSnapshot snapshot;
            snapshot.Version = ToUnderlying(GetCurrentSnapshotVersion());
            snapshot.Blocks = {TSharedRef::FromString(stringStream.Str())};
            DoLoadSnapshot(snapshot);
            UpdateConfig(Config_);
            AlertManager_->StartPeriodicActivity();
        }

        InputManager_->RegisterUnavailableInputChunks(/*reportIfFound*/ true);
        InitIntermediateChunkScraper();

        UpdateGroupedNeededResources();
        // NB(eshcherbin): This update is done to ensure that needed resources amount is computed.
        UpdateAllTasks();

        CheckTimeLimitExecutor_->Start();
        ProgressBuildExecutor_->Start();
        ExecNodesCheckExecutor_->Start();
        SuspiciousJobsYsonUpdater_->Start();
        MinNeededResourcesSanityCheckExecutor_->Start();
        ExecNodesUpdateExecutor_->Start();
        CheckTentativeTreeEligibilityExecutor_->Start();
        UpdateAccountResourceUsageLeasesExecutor_->Start();
        RunningJobStatisticsUpdateExecutor_->Start();
        SendRunningAllocationTimeStatisticsUpdatesExecutor_->Start();

        SpecManager_->SetConfigurator(ConfigureUpdate());

        if (auto maybeDelay = Spec_->TestingOperationOptions->DelayInsideMaterialize) {
            TDelayedExecutor::WaitForDuration(*maybeDelay);
        }

        if (State_ != EControllerState::Preparing) {
            return result;
        }
        State_ = EControllerState::Running;

        LogProgress(/*force*/ true);
    } catch (const std::exception& ex) {
        YT_TLOG_INFO("Failing operation after materialization failure")
            .With(ex);
        auto wrappedError = TError(NControllerAgent::EErrorCode::MaterializationFailed, "Materialization failed")
            .With(ex);
        DoFailOperation(wrappedError);
        return result;
    }

    InitialGroupedNeededResources_ = GetGroupedNeededResources();

    result.Suspend = Spec_->SuspendOperationAfterMaterialization;
    result.InitialNeededResources = GetNeededResources();
    result.InitialGroupedNeededResources = InitialGroupedNeededResources_;

    YT_TLOG_INFO("Materialization finished");

    OnOperationReady(/*suspended*/ false);

    return result;
}

void TOperationControllerBase::SaveSnapshot(IZeroCopyOutput* output)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    using NYT::Save;

    TSaveContext context(output);

    Save(context, NPhoenix::ITypeRegistry::Get()->GetUniverseDescriptor().GetSchemaYson());

    Save(context, this);

    context.Finish();
}

void TOperationControllerBase::SleepInRevive()
{
    if (auto delay = Spec_->TestingOperationOptions->DelayInsideRevive) {
        TDelayedExecutor::WaitForDuration(*delay);
    }
}

// COMPAT(pogorelov)
void TOperationControllerBase::ClearEmptyAllocationsInRevive()
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());
    EraseNodesIf(AllocationMap_, [] (const auto& idAllocation) { return !idAllocation.second.Joblet; });
}

TOperationControllerReviveResult TOperationControllerBase::Revive(bool suspended)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    // A fast path to stop revival if fail_on_job_restart = %true and
    // this is not a vanilla operation.
    ValidateRevivalAllowed();

    if (CleanStart_) {
        TOperationControllerReviveResult result;
        result.RevivedFromSnapshot = false;
        result.ControllerEpoch = ControllerEpoch_;
        static_cast<TOperationControllerPrepareResult&>(result) = Prepare();
        return result;
    }

    SleepInRevive();

    DoLoadSnapshot(Snapshot_);

    // Once again check that revival is allowed (now having the loaded snapshot).
    ValidateSnapshot();

    UpdateConfig(Config_);

    Snapshot_ = TOperationSnapshot();

    TOperationControllerReviveResult result;
    result.RevivedFromSnapshot = true;
    result.ControllerEpoch = ControllerEpoch_;
    result.RevivedBannedTreeIds = BannedTreeIds_;
    FillPrepareResult(&result);

    InitChunkListPools();

    SuppressLivePreviewIfNeeded();
    CreateLivePreviewTables();

    if (IsCompleted()) {
        OnOperationCompleted(/*interrupted*/ false);
        return result;
    }

    UpdateAllTasks();

    InputManager_->RegisterUnavailableInputChunks();
    InitIntermediateChunkScraper();

    if (UnavailableIntermediateChunkCount_ > 0) {
        IntermediateChunkScraper_->Start();
    }

    ReinstallLivePreview();

    if (!Config_->EnableJobRevival) {
        if (HasJobUniquenessRequirements() && RunningJobCount_ != 0) {
            THROW_ERROR_EXCEPTION(
                NScheduler::EErrorCode::OperationFailedOnJobRestart,
                "Reviving operation without job revival; failing operation since \"fail_on_job_restart\" option is set in operation spec or user job spec")
                .With("reason", EFailOnJobRestartReason::JobRevivalDisabled);
        }

        AbortAllJoblets(EAbortReason::JobRevivalDisabled, /*honestly*/ true);
    }

    UpdateGroupedNeededResources();
    // NB(eshcherbin): This update is done to ensure that needed resources amount is computed.
    UpdateAllTasks();

    result.NeededResources = GetNeededResources();

    ShouldUpdateProgressAttributesInCypress_ = true;
    ShouldUpdateLightOperationAttributes_ = true;

    // XXX(namorniradnug): duplication (see SafeMaterialize)
    // Probably something like "StartExecutors" would make sense
    PeakMemoryUsageUpdateExecutor_->Start();
    CheckTimeLimitExecutor_->Start();
    ProgressBuildExecutor_->Start();
    ExecNodesCheckExecutor_->Start();
    SuspiciousJobsYsonUpdater_->Start();
    MinNeededResourcesSanityCheckExecutor_->Start();
    ExecNodesUpdateExecutor_->Start();
    CheckTentativeTreeEligibilityExecutor_->Start();
    UpdateAccountResourceUsageLeasesExecutor_->Start();
    RunningJobStatisticsUpdateExecutor_->Start();
    SendRunningAllocationTimeStatisticsUpdatesExecutor_->Start();

    AlertManager_->StartPeriodicActivity();

    ClearEmptyAllocationsInRevive();

    result.RevivedAllocations.reserve(std::size(AllocationMap_));

    for (const auto& [_, allocation] : AllocationMap_) {
        const auto& joblet = allocation.Joblet;
        result.RevivedAllocations.push_back(TOperationControllerReviveResult::TRevivedAllocation{
            .AllocationId = AllocationIdFromJobId(joblet->JobId),
            .StartTime = joblet->StartTime,
            .PreemptibleProgressStartTime = joblet->PreemptibleProgressStartTime,
            .ResourceLimits = joblet->ResourceLimits,
            .DiskQuota = allocation.Resources.DiskQuota(),
            .TreeId = joblet->TreeId,
            .NodeId = joblet->NodeDescriptor.Id,
            .NodeAddress = NNodeTrackerClient::GetDefaultAddress(joblet->NodeDescriptor.Addresses),
            .AllocationGroupName = joblet->TaskName,
        });
    }

    result.GroupedNeededResources = GetGroupedNeededResources();
    result.InitialGroupedNeededResources = InitialGroupedNeededResources_;

    // Monitoring tags are transient by design.
    // So after revive we do reset the corresponding alert.
    SetOperationAlert(EOperationAlertType::UserJobMonitoringLimited, TError());

    SpecManager_->SetConfigurator(ConfigureUpdate());
    SpecManager_->ApplySpecPatchReviving();

    YT_TLOG_INFO("Operation revived");

    State_ = EControllerState::Running;

    OnOperationReady(suspended);

    OnOperationRevived();

    return result;
}

void TOperationControllerBase::AbortAllJoblets(EAbortReason abortReason, bool honestly)
{
    YT_TLOG_DEBUG("Aborting all joblets")
        .With("AbortReason", abortReason);

    std::vector<TJobToRelease> jobsToRelease;
    jobsToRelease.reserve(std::size(AllocationMap_));

    auto now = TInstant::Now();
    for (const auto& [_, allocation] : AllocationMap_) {
        if (!allocation.Joblet) {
            continue;
        }
        const auto& joblet = allocation.Joblet;

        auto jobSummary = CreateAbortedJobSummary(joblet->JobId, abortReason);

        jobSummary->FinishTime = now;

        UpdateJobletFromSummary(*jobSummary, joblet);
        LogFinishedJobFluently(ELogEventType::JobAborted, joblet, *jobSummary)
            .Item("reason").Value(abortReason);
        UpdateAggregatedFinishedJobStatistics(joblet, *jobSummary);

        GetJobProfiler()->ProfileAbortedJob(*joblet, *jobSummary);

        if (honestly) {
            joblet->Task->OnJobAborted(joblet, *jobSummary);
        }

        ReportControllerStateToArchive(joblet, EJobState::Aborted);
        ReportFinishTimeToArchive(joblet);
        ReportErrorToArchive(joblet, jobSummary->Error);

        Host_->AbortJob(
            joblet->JobId,
            abortReason,
            /*requestNewJob*/ false);

        jobsToRelease.push_back({joblet->JobId, {}});
    }
    AllocationMap_.clear();
    RunningJobCount_ = 0;

    CachedRunningJobs_.Flush();

    if (!std::empty(jobsToRelease)) {
        YT_TLOG_DEBUG("Releasing aborted jobs")
            .With("JobCount", std::size(jobsToRelease));

        Host_->ReleaseJobs(std::move(jobsToRelease));
    }
}

bool TOperationControllerBase::IsTransactionNeeded(ETransactionType type) const
{
    switch (type) {
        case ETransactionType::Async:
            return IsLegacyIntermediateLivePreviewSupported() || IsLegacyOutputLivePreviewSupported() || GetStderrTablePath();
        case ETransactionType::JournalNbd:
            return HasJournalNbdDiskRequests();
        case ETransactionType::Input:
            // Input transaction is managed by InputTransactionManager.
            YT_ABORT();
        case ETransactionType::Output:
        case ETransactionType::OutputCompletion:
            // NB: Cannot replace with OutputTables_.empty() here because output tables are not ready yet.
            return !GetOutputTablePaths().empty();
        case ETransactionType::Debug:
        case ETransactionType::DebugCompletion:
            return GetStderrTablePath() || GetCoreTablePath();
        default:
            YT_ABORT();
    }
}

ITransactionPtr TOperationControllerBase::AttachTransaction(
    TTransactionId transactionId,
    const NNative::IClientPtr& client,
    bool ping)
{
    TTransactionAttachOptions options;
    options.Ping = ping;
    options.PingAncestors = false;
    options.PingPeriod = Config_->OperationTransactionPingPeriod;
    return client->AttachTransaction(transactionId, options);
}

void TOperationControllerBase::StartTransactions()
{
    std::vector<TFuture<NNative::ITransactionPtr>> asyncResults = {
        StartTransaction(ETransactionType::Async, Client_),
        StartTransaction(ETransactionType::Output, OutputClient_, GetOutputTransactionParentId()),
        // NB: We do not start Debug transaction under User transaction since we want to save debug results
        // even if user transaction is aborted.
        StartTransaction(ETransactionType::Debug, Client_),
        StartTransaction(ETransactionType::JournalNbd, Client_),
    };

    auto inputTransactionsReadyFuture = InputTransactions_->Start(
        CreateTransactionAttributes(ETransactionType::Input));

    auto results = WaitFor(AllSet(asyncResults))
        .ValueOrThrow();

    {
        AsyncTransaction_ = results[0].ValueOrThrow();
        DebugTransaction_ = results[2].ValueOrThrow();
        JournalNbdTransaction_ = results[3].ValueOrThrow();
        auto guard = Guard(OutputTransactionLock_);
        OutputTransaction_ = results[1].ValueOrThrow();
    }

    WaitFor(inputTransactionsReadyFuture).ThrowOnError();
}

void TOperationControllerBase::InitInputStreamDirectory()
{
    std::vector<NChunkPools::TInputStreamDescriptor> inputStreams;
    inputStreams.reserve(InputManager_->GetInputTables().size());
    for (const auto& [tableIndex, inputTable] : SEnumerate(InputManager_->GetInputTables())) {
        for (const auto& [rangeIndex, range] : SEnumerate(inputTable->Path.GetRanges())) {
            auto& descriptor = inputStreams.emplace_back(
                inputTable->Teleportable,
                inputTable->IsPrimary(),
                /*isVersioned*/ inputTable->Dynamic);
            descriptor.SetTableIndex(tableIndex);
            descriptor.SetRangeIndex(rangeIndex);
        }
    }
    InputStreamDirectory_ = TInputStreamDirectory(std::move(inputStreams));

    YT_TLOG_INFO("Input stream directory prepared")
        .With("InputStreamCount", InputStreamDirectory_.GetDescriptorCount());
}

const TInputStreamDirectory& TOperationControllerBase::GetInputStreamDirectory() const
{
    return InputStreamDirectory_;
}

int TOperationControllerBase::GetPrimaryInputTableCount() const
{
    return std::ranges::count_if(
        InputManager_->GetInputTables(),
        &TInputTable::IsPrimary);
}

TTransactionId TOperationControllerBase::GetInputTransactionParentId()
{
    return UserTransactionId_;
}

TTransactionId TOperationControllerBase::GetOutputTransactionParentId()
{
    return UserTransactionId_;
}

TAutoMergeDirector* TOperationControllerBase::GetAutoMergeDirector()
{
    return AutoMergeDirector_.get();
}

TFuture<TCellTag> TOperationControllerBase::PickChunkHostCellTag(const NNative::IClientPtr& client) const
{
    auto connection = client->GetNativeConnection();
    return connection->GetMasterCellDirectorySynchronizer()->RecentSync()
        .Apply(BIND([connection] {
            auto cellTags = connection
                ->GetMasterCellDirectory()
                ->GetMasterCellTagsWithRole(NCellMasterClient::EMasterCellRole::ChunkHost);
            if (cellTags.empty()) {
                THROW_ERROR_EXCEPTION("No master cells with chunk host role found");
            }

            return cellTags[RandomNumber(cellTags.size())];
        }));
}

TFuture<NNative::ITransactionPtr> TOperationControllerBase::StartTransaction(
    ETransactionType type,
    const NNative::IClientPtr& client,
    TTransactionId parentTransactionId)
{
    if (!IsTransactionNeeded(type)) {
        YT_TLOG_INFO("Skipping transaction as it is not needed")
            .With("Type", type);
        return MakeFuture(NNative::ITransactionPtr());
    }

    auto collectTableCellTags = [] (const std::vector<TOutputTablePtr>& tables) {
        TCellTagList result;

        for (const auto& table : tables) {
            if (!table) {
                continue;
            }

            if (table->ExternalCellTag == NObjectClient::InvalidCellTag) {
                result.push_back(CellTagFromId(table->ObjectId));
            } else {
                result.push_back(table->ExternalCellTag);
            }

            for (const auto& [_, id] : table->OutputChunkTreeIds) {
                if (TypeFromId(id) != EObjectType::ChunkList) {
                    result.push_back(CellTagFromId(id));
                }
            }
        }

        return result;
    };

    auto replicateToCellTags = [&] () -> TCellTagList {
        if (GetConfig()->UseLazyTransactionExternalization) {
            return {};
        }

        switch (type) {
            // NB: These transactions are started when no basic attributes have been
            // fetched yet and collecting cell tags is therefore useless.
            case ETransactionType::Async:
            case ETransactionType::JournalNbd:
            case ETransactionType::Input:
            case ETransactionType::Output:
            case ETransactionType::Debug:
                return {};

            case ETransactionType::OutputCompletion:
                return collectTableCellTags(OutputTables_);

            case ETransactionType::DebugCompletion:
                return collectTableCellTags({StderrTable_, CoreTable_});

            default:
                YT_ABORT();
        }
    }();

    SortUnique(replicateToCellTags);

    YT_TLOG_INFO("Starting transaction")
        .With("Type", type)
        .With("ParentId", parentTransactionId)
        .With("ReplicateToCellTags", replicateToCellTags);

    TTransactionStartOptions options;
    options.AutoAbort = false;
    options.PingAncestors = false;
    options.Attributes = CreateTransactionAttributes(type);
    options.ParentId = parentTransactionId;
    options.Timeout = Config_->OperationTransactionTimeout;
    options.PingPeriod = Config_->OperationTransactionPingPeriod;
    options.ReplicateToMasterCellTags = std::move(replicateToCellTags);
    TFuture<NNative::ITransactionPtr> transactionFuture;
    if (type == ETransactionType::JournalNbd) {
        // Journal NBD chunk lists and chunks are created at the transaction's native cell.
        transactionFuture = PickChunkHostCellTag(client)
            .Apply(BIND([client, options = std::move(options)] (TCellTag cellTag) mutable {
                options.CoordinatorMasterCellTag = cellTag;
                return client->StartNativeTransaction(NTransactionClient::ETransactionType::Master, options);
            }));
    } else {
        transactionFuture = client->StartNativeTransaction(
            NTransactionClient::ETransactionType::Master,
            options);
    }

    return transactionFuture.Apply(BIND([=, this, this_ = MakeStrong(this)] (const TErrorOr<NNative::ITransactionPtr>& transactionOrError) {
        THROW_ERROR_EXCEPTION_IF_FAILED(
            transactionOrError,
            "Error starting %Qlv transaction",
            type);

        auto transaction = transactionOrError.Value();

        YT_TLOG_INFO("Transaction started")
            .With("Type", type)
            .With("TransactionId", transaction->GetId());

        return transaction;
    }));
}

TFuture<void> TOperationControllerBase::AbortInputTransactions() const
{
    if (InputTransactions_) {
        return InputTransactions_->Abort(SchedulerInputClient_);
    }
    return OKFuture;
}

void TOperationControllerBase::PickIntermediateDataCells()
{
    if (GetOutputTablePaths().empty()) {
        return;
    }

    WaitForFast(OutputClient_
        ->GetNativeConnection()
        ->GetMasterCellDirectorySynchronizer()
        ->RecentSync())
        .ThrowOnError();

    IntermediateOutputCellTagList_ = OutputClient_
        ->GetNativeConnection()
        ->GetMasterCellDirectory()
        ->GetMasterCellTagsWithRole(NCellMasterClient::EMasterCellRole::ChunkHost);
    if (IntermediateOutputCellTagList_.empty()) {
        THROW_ERROR_EXCEPTION("No master cells with chunk host role found");
    }

    int intermediateDataCellCount = std::min<int>(Config_->IntermediateOutputMasterCellCount, IntermediateOutputCellTagList_.size());
    // TODO(max42, gritukan): Remove it when new live preview will be ready.
    if (IsLegacyIntermediateLivePreviewSupported()) {
        intermediateDataCellCount = 1;
    }

    PartialShuffle(
        IntermediateOutputCellTagList_.begin(),
        IntermediateOutputCellTagList_.begin() + intermediateDataCellCount,
        IntermediateOutputCellTagList_.end());
    IntermediateOutputCellTagList_.resize(intermediateDataCellCount);

    YT_TLOG_DEBUG("Intermediate data cells picked")
        .With("CellTags", IntermediateOutputCellTagList_);
}

void TOperationControllerBase::InitChunkListPools()
{
    if (!GetOutputTablePaths().empty()) {
        OutputChunkListPool_ = New<TChunkListPool>(
            Config_,
            OutputClient_,
            CancelableInvokerPool_,
            OperationId_,
            OutputTransaction_->GetId(),
            GetConfig()->UseLazyTransactionExternalization);

        CellTagToRequiredOutputChunkListCount_.clear();
        for (const auto& table : OutputTables_) {
            ++CellTagToRequiredOutputChunkListCount_[table->ExternalCellTag];

            if (table->Dynamic &&
                OperationType_ == EOperationType::RemoteCopy &&
                table->TableUploadOptions.TableSchema->HasHunkColumns())
            {
                if (!OutputHunkChunkListPool_) {
                    OutputHunkChunkListPool_ = New<TChunkListPool>(
                        Config_,
                        OutputClient_,
                        CancelableInvokerPool_,
                        OperationId_,
                        OutputTransaction_->GetId(),
                        GetConfig()->UseLazyTransactionExternalization,
                        EChunkListKind::Hunk);

                    CellTagToRequiredOutputHunkChunkListCount_.clear();
                }

                ++CellTagToRequiredOutputHunkChunkListCount_[table->ExternalCellTag];
            }
        }

        for (auto cellTag : IntermediateOutputCellTagList_) {
            ++CellTagToRequiredOutputChunkListCount_[cellTag];
        }
    }

    if (DebugTransaction_) {
        DebugChunkListPool_ = New<TChunkListPool>(
            Config_,
            OutputClient_,
            CancelableInvokerPool_,
            OperationId_,
            DebugTransaction_->GetId(),
            GetConfig()->UseLazyTransactionExternalization);
    }

    CellTagToRequiredDebugChunkListCount_.clear();
    if (StderrTable_) {
        ++CellTagToRequiredDebugChunkListCount_[StderrTable_->ExternalCellTag];
    }
    if (CoreTable_) {
        ++CellTagToRequiredDebugChunkListCount_[CoreTable_->ExternalCellTag];
    }

    if (JournalNbdTransaction_) {
        JournalNbdChunkListPool_ = New<TChunkListPool>(
            Config_,
            OutputClient_,
            CancelableInvokerPool_,
            OperationId_,
            JournalNbdTransaction_->GetId(),
            GetConfig()->UseLazyTransactionExternalization,
            EChunkListKind::Scratch);
    }

    YT_TLOG_DEBUG("Preallocating chunk lists");
    for (const auto& [cellTag, count] : CellTagToRequiredOutputChunkListCount_) {
        Y_UNUSED(OutputChunkListPool_->HasEnough(cellTag, count));
    }
    for (const auto& [cellTag, count] : CellTagToRequiredOutputHunkChunkListCount_) {
        Y_UNUSED(OutputHunkChunkListPool_->HasEnough(cellTag, count));
    }
    for (const auto& [cellTag, count] : CellTagToRequiredDebugChunkListCount_) {
        YT_VERIFY(DebugChunkListPool_);
        Y_UNUSED(DebugChunkListPool_->HasEnough(cellTag, count));
    }
    if (JournalNbdChunkListPool_) {
        Y_UNUSED(JournalNbdChunkListPool_->HasEnough(CellTagFromId(JournalNbdTransaction_->GetId()), /*count*/ 1));
    }
}

void TOperationControllerBase::InitIntermediateChunkScraper()
{
    // NB(arkady-e1ppa):
    // invoker and invokerPool are used only for the interaction with controller.
    // Heavy job of the ChunkScraper is performed in separate scraper invoker.
    IntermediateChunkScraper_ = New<TIntermediateChunkScraper>(
        Config_->ChunkScraper,
        GetCancelableInvoker(),
        CancelableInvokerPool_,
        ChunkScraperHeavyInvoker_,
        Host_->GetChunkLocationThrottlerManager(),
        OutputClient_,
        OutputNodeDirectory_,
        BIND_NO_PROPAGATE([this, weakThis = MakeWeak(this)] {
            if (auto this_ = weakThis.Lock()) {
                return GetAliveIntermediateChunks();
            }
            return THashSet<TChunkId>();
        }),
        BIND_NO_PROPAGATE(&TThis::OnIntermediateChunkBatchLocated, MakeWeak(this))
            .Via(GetCancelableInvoker()),
        GetChunkAvailabilityPolicy(),
        Logger);
}

bool TOperationControllerBase::TryInitAutoMerge(int outputChunkCountEstimate)
{
    AutoMergeEnabled_.resize(OutputTables_.size(), false);

    const auto& autoMergeSpec = Spec_->AutoMerge;
    auto mode = autoMergeSpec->Mode;

    if (mode == EAutoMergeMode::Disabled) {
        return false;
    }

    auto autoMergeError = GetAutoMergeError();
    if (!autoMergeError.IsOK()) {
        SetOperationAlert(EOperationAlertType::AutoMergeDisabled, autoMergeError);
        return false;
    }

    auto [maxIntermediateChunkCount, chunkCountPerMergeJob] = [&] () -> std::pair<i64, i64> {
        switch (mode) {
            case EAutoMergeMode::Relaxed:
                return {std::numeric_limits<int>::max() / 4, 500};

            case EAutoMergeMode::Economy: {
                i64 chunkCount = std::max(500, static_cast<int>(2.5 * sqrt(outputChunkCountEstimate)));
                return {chunkCount * OutputTables_.size(), chunkCount / 10};
            }

            case EAutoMergeMode::Manual:
                return {
                    *autoMergeSpec->MaxIntermediateChunkCount,
                    *autoMergeSpec->ChunkCountPerMergeJob,
                };

            default:
                YT_ABORT();
        }
    }();

    YT_VERIFY(EstimatedInputStatistics_);
    const i64 desiredChunkSize = autoMergeSpec->JobIO->TableWriter->DesiredChunkSize;
    const i64 maxChunkDataWeight = std::max<i64>(std::min(autoMergeSpec->JobIO->TableWriter->DesiredChunkWeight / 2, Spec_->MaxDataWeightPerJob / 2), 1);
    const i64 desiredChunkDataWeight = std::clamp<i64>(SignedSaturationConversion(desiredChunkSize / EstimatedInputStatistics_->CompressionRatio), 1, maxChunkDataWeight);
    const i64 dataWeightPerJob = desiredChunkDataWeight;

    // NB: If row count limit is set on any output table, we do not
    // enable auto merge as it prematurely stops the operation
    // because wrong statistics are currently used when checking row count.
    for (const auto& [index, table] : SEnumerate(OutputTables_)) {
        if (table->Path.GetRowCountLimit()) {
            YT_TLOG_INFO("Output table has row count limit, force disabling auto merge")
                .With("TableIndex", index);
            auto error = TError("Output table has row count limit, force disabling auto merge")
                .With("table_index", index);
            SetOperationAlert(EOperationAlertType::AutoMergeDisabled, error);
            return false;
        }
    }

    YT_TLOG_INFO("Auto merge parameters calculated")
        .With("Mode", mode)
        .With("OutputChunkCountEstimate", outputChunkCountEstimate)
        .With("MaxIntermediateChunkCount", maxIntermediateChunkCount)
        .With("ChunkCountPerMergeJob", chunkCountPerMergeJob)
        .With("ChunkSizeThreshold", autoMergeSpec->ChunkSizeThreshold)
        .With("DesiredChunkSize", desiredChunkSize)
        .With("DesiredChunkDataWeight", desiredChunkDataWeight)
        .With("MaxChunkDataWeight", maxChunkDataWeight)
        .With("IntermediateChunkUnstageMode", GetIntermediateChunkUnstageMode());

    AutoMergeDirector_ = std::make_unique<TAutoMergeDirector>(
        maxIntermediateChunkCount,
        chunkCountPerMergeJob,
        Logger);

    bool sortedOutputAutoMergeRequired = false;
    std::vector<TOutputStreamDescriptorPtr> outputStreamDescriptors;

    {
        const auto& standardStreamDescriptors = GetStandardStreamDescriptors();

        outputStreamDescriptors.reserve(OutputTables_.size());
        for (const auto& [index, outputTable] : SEnumerate(OutputTables_)) {
            if (!outputTable->Path.GetAutoMerge()) {
                continue;
            }
            if (outputTable->TableUploadOptions.TableSchema->IsSorted()) {
                sortedOutputAutoMergeRequired = true;
            } else {
                auto streamDescriptor = standardStreamDescriptors[index]->Clone();
                // Auto-merge jobs produce single output, so we override the table
                // index in writer options with 0.
                streamDescriptor->TableWriterOptions = CloneYsonStruct(streamDescriptor->TableWriterOptions);
                streamDescriptor->TableWriterOptions->TableIndex = 0;
                outputStreamDescriptors.push_back(std::move(streamDescriptor));
                AutoMergeEnabled_[index] = true;
            }
        }
    }

    bool autoMergeEnabled = !outputStreamDescriptors.empty();
    if (autoMergeEnabled) {
        AutoMergeTask_ = New<TAutoMergeTask>(
            /*taskHost*/ this,
            chunkCountPerMergeJob,
            autoMergeSpec->ChunkSizeThreshold,
            maxChunkDataWeight,
            dataWeightPerJob,
            std::move(outputStreamDescriptors),
            std::vector<TInputStreamDescriptorPtr>{});
        RegisterTask(AutoMergeTask_);
    }

    if (sortedOutputAutoMergeRequired && !autoMergeEnabled) {
        auto error = TError("Sorted output with auto merge is not supported for now, it will be done in YT-8024");
        SetOperationAlert(EOperationAlertType::AutoMergeDisabled, error);
    }

    return autoMergeEnabled;
}

const NLogging::TLogger& TOperationControllerBase::GetLogger() const
{
    return Logger;
}

IYPathServicePtr TOperationControllerBase::BuildZombieOrchid()
{
    IYPathServicePtr orchid;
    if (auto controllerOrchid = GetOrchid()) {
        auto ysonOrError = WaitFor(AsyncYPathGet(controllerOrchid, ""));
        if (!ysonOrError.IsOK()) {
            return nullptr;
        }
        auto yson = ysonOrError.Value();
        if (!yson) {
            return nullptr;
        }
        auto producer = TYsonProducer(BIND([yson = std::move(yson)] (IYsonConsumer* consumer) {
            consumer->OnRaw(yson);
        }));
        orchid = IYPathService::FromProducer(std::move(producer))
            ->Via(Host_->GetControllerThreadPoolInvoker());
    }
    return orchid;
}

std::vector<TOutputStreamDescriptorPtr> TOperationControllerBase::GetAutoMergeStreamDescriptors()
{
    auto streamDescriptors = GetStandardStreamDescriptors();
    YT_VERIFY(GetAutoMergeDirector());

    std::optional<std::string> intermediateDataAccount;
    if (Spec_->AutoMerge->UseIntermediateDataAccount) {
        ValidateAccountPermission(Spec_->IntermediateDataAccount, EPermission::Use);
        intermediateDataAccount = Spec_->IntermediateDataAccount;
    }

    YT_VERIFY(std::ssize(streamDescriptors) <= std::ssize(AutoMergeEnabled_));

    int autoMergeTaskTableIndex = 0;
    for (const auto& [autoMergeEnabled, streamDescriptor] : Zip(AutoMergeEnabled_, streamDescriptors)) {
        if (!autoMergeEnabled) {
            continue;
        }
        streamDescriptor = streamDescriptor->Clone();
        streamDescriptor->DestinationPool = AutoMergeTask_->GetChunkPoolInput();
        streamDescriptor->ChunkMapping = AutoMergeTask_->GetChunkMapping();
        streamDescriptor->ImmediatelyUnstageChunkLists = true;
        streamDescriptor->RequiresRecoveryInfo = true;
        // NB. The vertex descriptor for auto merge task must be empty, as TAutoMergeTask builds both input
        // and output edges. The underlying operation must not build an output edge, as it doesn't know
        // whether the resulting vertex is shallow_auto_merge or auto_merge.
        streamDescriptor->TargetDescriptor = {};
        streamDescriptor->StreamChunkPoolIndex = autoMergeTaskTableIndex++;
        if (intermediateDataAccount) {
            streamDescriptor->TableWriterOptions->Account = *intermediateDataAccount;
        }
    }
    return streamDescriptors;
}

THashSet<TChunkId> TOperationControllerBase::GetAliveIntermediateChunks() const
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(InvokerPool_);

    THashSet<TChunkId> intermediateChunks;

    for (const auto& [chunkId, job] : ChunkOriginMap_) {
        // The scraper only needs chunks whose recovery can still affect a destination task.
        if ((!job->Suspended || !job->Restartable) && job->SourceTask->IsJobOutputNeeded(job)) {
            intermediateChunks.insert(chunkId);
        }
    }

    return intermediateChunks;
}

void TOperationControllerBase::ReinstallLivePreview()
{
    if (IsLegacyOutputLivePreviewSupported()) {
        for (const auto& table : OutputTables_) {
            std::vector<TChunkTreeId> childIds;
            childIds.reserve(table->OutputChunkTreeIds.size());
            for (const auto& [key, chunkTreeId] : table->OutputChunkTreeIds) {
                childIds.push_back(chunkTreeId);
            }
            YT_UNUSED_FUTURE(Host_->AttachChunkTreesToLivePreview(
                AsyncTransaction_->GetId(),
                table->LivePreviewTableId,
                childIds));
        }
    }

    if (IsLegacyIntermediateLivePreviewSupported()) {
        std::vector<TChunkTreeId> childIds;
        childIds.reserve(ChunkOriginMap_.size());
        for (const auto& [chunkId, job] : ChunkOriginMap_) {
            if (!job->Suspended) {
                childIds.push_back(chunkId);
            }
        }
        YT_UNUSED_FUTURE(Host_->AttachChunkTreesToLivePreview(
            AsyncTransaction_->GetId(),
            IntermediateTable_->LivePreviewTableId,
            childIds));
    }
}

void TOperationControllerBase::DoLoadSnapshot(const TOperationSnapshot& snapshot)
{
    YT_TLOG_INFO("Started loading snapshot")
        .With("Size", GetByteSize(snapshot.Blocks))
        .With("BlockCount", snapshot.Blocks.size())
        .With("Version", snapshot.Version);

    // Deserialization errors must be fatal.
    TCrashOnDeserializationErrorGuard crashOnDeserializationErrorGuard;

    // Snapshot loading must be synchronous.
    TOneShotContextSwitchGuard oneShotContextSwitchGuard(
        BIND([this, this_ = MakeStrong(this)] {
            YT_TLOG_WARNING("Context switch while loading snapshot")
                .With("StackTrace", DumpBacktrace());
        }));

    TChunkedInputStream input(snapshot.Blocks);

    TLoadContext context(
        &input,
        RowBuffer_,
        static_cast<ESnapshotVersion>(snapshot.Version));

    if (context.GetVersion() >= ESnapshotVersion::PhoenixSchema) {
        auto schemaYson = Load<TYsonString>(context);
        auto schema = ConvertTo<NPhoenix::TUniverseSchemaPtr>(schemaYson);
        if (GetConfig()->EnableSnapshotPhoenixSchemaDuringSnapshotLoading) {
            context.SetSchema(schema);
        }
    }

    NPhoenix::NDetail::TSerializer::InplaceLoad(context, this);

    for (const auto& task : Tasks_) {
        task->Initialize();
    }
    InitializeOrchid();

    YT_TLOG_INFO("Finished loading snapshot");
}

void TOperationControllerBase::StartOutputCompletionTransaction()
{
    if (!OutputTransaction_) {
        return;
    }

    OutputCompletionTransaction_ = WaitFor(StartTransaction(
        ETransactionType::OutputCompletion,
        OutputClient_,
        OutputTransaction_->GetId()))
        .ValueOrThrow();

    // Set transaction id to Cypress.
    {
        const auto& client = Host_->GetClient();
        auto proxy = CreateObjectServiceWriteProxy(client);

        auto path = GetOperationPath(OperationId_) + "/@output_completion_transaction_id";
        auto req = TYPathProxy::Set(path);
        req->set_value(ToProto(ConvertToYsonStringNestingLimited(OutputCompletionTransaction_->GetId())));
        WaitFor(proxy.Execute(req))
            .ThrowOnError();
    }
}

void TOperationControllerBase::CommitOutputCompletionTransaction()
{
    auto outputCompletionTransactionId = OutputCompletionTransaction_
        ? OutputCompletionTransaction_->GetId()
        : NullTransactionId;

    YT_TLOG_INFO("Committing output completion transaction and setting committed attribute")
        .With("TransactionId", outputCompletionTransactionId);

    auto fetchAttributeAsObjectId = [&, this] (
        const TYPath& path,
        TStringBuf attribute,
        TTransactionId transactionId = NullTransactionId)
    {
        auto getRequest = TYPathProxy::Get(Format("%v/@%v", path, attribute));
        if (transactionId != NullTransactionId) {
            SetTransactionId(getRequest, transactionId);
        }

        auto proxy = CreateObjectServiceReadProxy(
            Host_->GetClient(),
            EMasterChannelKind::Follower);
        auto getResponse = WaitFor(proxy.Execute(getRequest))
            .ValueOrThrow();

        return ConvertTo<TObjectId>(TYsonString(getResponse->value()));
    };

    auto operationCypressNodeId = fetchAttributeAsObjectId(
        GetOperationPath(OperationId_),
        IdAttributeName,
        outputCompletionTransactionId);

    auto proxy = CreateObjectServiceWriteProxy(Host_->GetClient());

    auto path = GetOperationPath(OperationId_) + "/@" + CommittedAttribute;
    auto req = TYPathProxy::Set(path);
    SetTransactionId(req, outputCompletionTransactionId);
    req->set_value(ToProto(ConvertToYsonStringNestingLimited(true)));
    WaitFor(proxy.Execute(req))
        .ThrowOnError();

    if (OutputCompletionTransaction_) {
        // NB: Every set to `@committed` acquires lock which is promoted to
        // user's transaction on scheduler's transaction commit. To avoid this
        // we manually merge branched node and detach it from transaction.

        auto parentTransactionId = fetchAttributeAsObjectId(
            FromObjectId(outputCompletionTransactionId),
            ParentIdAttributeName);

        TTransactionCommitOptions options;
        options.PrerequisiteTransactionIds.push_back(IncarnationIdToTransactionId(Host_->GetIncarnationId()));

        WaitFor(OutputCompletionTransaction_->Commit(options))
            .ThrowOnError();
        OutputCompletionTransaction_.Reset();

        ManuallyMergeBranchedCypressNode(operationCypressNodeId, parentTransactionId);

        if (Config_->TestingOptions->AbortOutputTransactionAfterCompletionTransactionCommit) {
            TTransactionAbortOptions options;
            options.Force = true;
            WaitFor(OutputTransaction_->Abort(options))
                .ThrowOnError();
        }
    }

    CommitFinished_ = true;

    YT_TLOG_INFO("Output completion transaction committed and committed attribute set")
        .With("TransactionId", outputCompletionTransactionId);
}

void TOperationControllerBase::ManuallyMergeBranchedCypressNode(
    NCypressClient::TNodeId nodeId,
    TTransactionId transactionId)
{
    YT_TLOG_DEBUG("Trying to merge operation Cypress node manually to reduce transaction lock count")
        .With("CypressNodeId", nodeId)
        .With("TransactionId", transactionId)
        .With("OperationId", OperationId_);

    try {
        auto targetCellTag = CellTagFromId(nodeId);

        auto coordinatorCellTag = CellTagFromId(transactionId);
        auto coordinatorCellId = Client_->GetNativeConnection()->GetMasterCellId(coordinatorCellTag);
        auto targetCellId = Client_->GetNativeConnection()->GetMasterCellId(targetCellTag);

        // TODO(h0pless): remove SequoiaCypressOrderingTag when fine-grained locks will be the default.
        TCellIdToStrongOrderingTagSet strongOrderingTags{{coordinatorCellId, {NNative::SequoiaCypressOrderingTag, ToString(transactionId)}}};
        // NB: targetCellId may be the same as coordinatorCellId.
        strongOrderingTags[targetCellId].insert({NNative::SequoiaCypressOrderingTag, ToString(nodeId), ToString(transactionId)});
        if (coordinatorCellTag != targetCellTag) {
            // Output completion transaction should become committed on node's
            // native cell.
            auto channel = Host_->GetClient()->GetMasterChannelOrThrow(
                EMasterChannelKind::Leader,
                targetCellTag);
            auto proxy = NHiveClient::THiveServiceProxy(std::move(channel));
            auto request = proxy.SyncWithOthers();
            ToProto(
                request->add_src_cell_ids(),
                coordinatorCellId);
            WaitFor(request->Invoke())
                .ThrowOnError();
        }

        // It is just a way to run custom logic at master.
        // Note that output completion transaction cannot be used here because
        // it's a Cypress transaction while a system is required to run
        // transaction actions.
        auto helperTransaction = WaitFor(Host_->GetClient()->StartNativeTransaction(
            NTransactionClient::ETransactionType::Master,
            {
                .CoordinatorMasterCellTag = targetCellTag,
                .StartCypressTransaction = false,
            }))
            .ValueOrThrow();
        NNative::NProto::TReqMergeToTrunkAndUnlockNode reqCommitBranchNode;
        ToProto(reqCommitBranchNode.mutable_transaction_id(), transactionId);
        ToProto(reqCommitBranchNode.mutable_node_id(), nodeId);

        helperTransaction->AddAction(
            targetCellId,
            MakeTransactionActionData(reqCommitBranchNode));

        TTransactionCommitOptions options;
        // In case of Cypress tx mirroring this system tx have to be committed
        // after all nested Cypress transactions are finished.
        if (IsCypressTransactionMirroredToSequoia(transactionId)) {
            options.StrongOrderingTags = strongOrderingTags;
        }
        WaitFor(helperTransaction->Commit(options))
            .ThrowOnError();
    } catch (const std::exception& ex) {
        YT_TLOG_ERROR("Failed to manually merge branched operation Cypress node")
            .With("CypressNodeId", nodeId)
            .With("TransactionId", transactionId)
            .With("OperationId", OperationId_)
            .With(ex);
    }
}

void TOperationControllerBase::StartDebugCompletionTransaction()
{
    if (!DebugTransaction_) {
        return;
    }

    DebugCompletionTransaction_ = WaitFor(StartTransaction(
        ETransactionType::DebugCompletion,
        OutputClient_,
        DebugTransaction_->GetId()))
        .ValueOrThrow();

    // Set transaction id to Cypress.
    {
        auto proxy = CreateObjectServiceWriteProxy(Host_->GetClient());

        auto path = GetOperationPath(OperationId_) + "/@debug_completion_transaction_id";
        auto req = TYPathProxy::Set(path);
        req->set_value(ToProto(ConvertToYsonStringNestingLimited(DebugCompletionTransaction_->GetId())));
        WaitFor(proxy.Execute(req))
            .ThrowOnError();
    }
}

void TOperationControllerBase::CommitDebugCompletionTransaction()
{
    if (!DebugCompletionTransaction_) {
        return;
    }

    auto debugCompletionTransactionId = DebugCompletionTransaction_->GetId();

    YT_TLOG_INFO("Committing debug completion transaction")
        .With("TransactionId", debugCompletionTransactionId);

    TTransactionCommitOptions options;
    options.PrerequisiteTransactionIds.push_back(IncarnationIdToTransactionId(Host_->GetIncarnationId()));
    WaitFor(DebugCompletionTransaction_->Commit(options))
        .ThrowOnError();
    DebugCompletionTransaction_.Reset();

    YT_TLOG_INFO("Debug completion transaction committed")
        .With("TransactionId", debugCompletionTransactionId);
}

void TOperationControllerBase::SleepInCommitStage(EDelayInsideOperationCommitStage desiredStage)
{
    auto delay = Spec_->TestingOperationOptions->DelayInsideOperationCommit;
    auto stage = Spec_->TestingOperationOptions->DelayInsideOperationCommitStage;
    auto skipOnSecondEntrance = Spec_->TestingOperationOptions->NoDelayOnSecondEntranceToCommit;

    if (Config_->TestingOptions->EnableCypressSleepState) {
        auto proxy = CreateObjectServiceWriteProxy(Host_->GetClient());

        auto path = GetOperationPath(OperationId_) + "/@testing";
        auto req = TYPathProxy::Get(path);
        auto rspOrError = WaitFor(proxy.Execute(req));
        if (rspOrError.IsOK()) {
            auto rspNode = ConvertToNode(NYson::TYsonString(rspOrError.ValueOrThrow()->value()));
            CommitSleepStarted_ = rspNode->AsMap()->GetChildValueOrThrow<bool>("commit_sleep_started");
        }
    }

    if (delay && stage && *stage == desiredStage && (!CommitSleepStarted_ || !skipOnSecondEntrance)) {
        CommitSleepStarted_ = true;
        TDelayedExecutor::WaitForDuration(*delay);
    }
}

i64 TOperationControllerBase::GetPartSize(EOutputTableType tableType)
{
    if (tableType == EOutputTableType::Stderr) {
        return GetStderrTableWriterConfig()->MaxPartSize;
    }
    if (tableType == EOutputTableType::Core) {
        return GetCoreTableWriterConfig()->MaxPartSize;
    }

    YT_ABORT();
}

void TOperationControllerBase::BuildFeatureYson(TFluentAny fluent) const
{
    fluent.BeginList()
        .Item().Value(ControllerFeatures_)
        .DoFor(Tasks_, [] (TFluentList fluent, const TTaskPtr& task) {
            fluent.Item().Do(BIND(&TTask::BuildFeatureYson, task));
        })
    .EndList();
}

void TOperationControllerBase::CommitFeatures()
{
    LogStructuredEventFluently(ControllerFeatureStructuredLogger(), NLogging::ELogLevel::Info)
        .Item("operation_id").Value(ToString(GetOperationId()))
        .Item("start_time").Value(StartTime_)
        .Item("finish_time").Value(FinishTime_)
        .Item("experiment_assignment_names").DoListFor(
            ExperimentAssignments_,
            [] (TFluentList fluent, const TExperimentAssignmentPtr& experiment) {
                fluent.Item().Value(experiment->GetName());
            })
        .Item("features").Do(
            BIND(&TOperationControllerBase::BuildFeatureYson, Unretained(this)));

    auto featureYson = BuildYsonStringFluently().Do(
        BIND(&TOperationControllerBase::BuildFeatureYson, Unretained(this)));
    ValidateYson(featureYson, GetYsonNestingLevelLimit());

    WaitFor(Host_->UpdateControllerFeatures(featureYson))
        .ThrowOnError();
}

void TOperationControllerBase::FinalizeFeatures()
{
    FinishTime_ = TInstant::Now();

    for (const auto& task : Tasks_) {
        task->FinalizeFeatures();
    }

    auto inputStatisticsOrZeros = EstimatedInputStatistics_.value_or(TInputStatistics());
    ControllerFeatures_.AddTag("authenticated_user", GetAuthenticatedUser());
    ControllerFeatures_.AddTag("operation_type", GetOperationType());
    ControllerFeatures_.AddTag("total_estimated_input_data_weight", inputStatisticsOrZeros.DataWeight);
    ControllerFeatures_.AddTag("total_estimated_input_row_count", inputStatisticsOrZeros.RowCount);
    ControllerFeatures_.AddTag("total_estimated_input_value_count", inputStatisticsOrZeros.ValueCount);
    ControllerFeatures_.AddTag("total_estimated_input_chunk_count", inputStatisticsOrZeros.ChunkCount);
    ControllerFeatures_.AddTag("total_estimated_input_compressed_data_size", inputStatisticsOrZeros.CompressedDataSize);
    ControllerFeatures_.AddTag("total_estimated_input_uncompressed_data_size", inputStatisticsOrZeros.UncompressedDataSize);
    ControllerFeatures_.AddTag("total_job_count", GetTotalJobCount());

    ControllerFeatures_.AddSingular("operation_count", 1);
    ControllerFeatures_.AddSingular("wall_time", (FinishTime_ - StartTime_).MilliSeconds());
    ControllerFeatures_.AddSingular("peak_controller_memory_usage", PeakMemoryUsage_);

    ControllerFeatures_.AddSingular(
        "job_count",
        BuildYsonNodeFluently().Value(GetTotalJobCounter()));
}

void TOperationControllerBase::FinalizeSubscriptions()
{
    for (const auto& task : Tasks_) {
        task->FinalizeSubscriptions();
    }
}

void TOperationControllerBase::SafeCommit()
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    YT_TLOG_INFO("Committing results");

    SleepInCommitStage(EDelayInsideOperationCommitStage::Start);

    RemoveRemainingJobsOnOperationFinished();

    FinalizeSubscriptions();

    FinalizeFeatures();

    StartOutputCompletionTransaction();
    StartDebugCompletionTransaction();

    SleepInCommitStage(EDelayInsideOperationCommitStage::Stage1);
    BeginUploadOutputTables(UpdatingTables_);
    SleepInCommitStage(EDelayInsideOperationCommitStage::Stage2);
    TeleportOutputChunks();
    SleepInCommitStage(EDelayInsideOperationCommitStage::Stage3);
    AttachOutputChunks(UpdatingTables_);
    SleepInCommitStage(EDelayInsideOperationCommitStage::Stage4);
    EndUploadOutputTables(UpdatingTables_);
    SleepInCommitStage(EDelayInsideOperationCommitStage::Stage5);

    CustomCommit();
    CommitFeatures();

    if (Config_->RegisterLockableDynamicTables) {
        THashMap<TCellTag, std::vector<TTableId>> lockableOutputDynamicTables;
        ForEachLockableDynamicTable([&lockableOutputDynamicTables] (const TOutputTablePtr& table) {
            lockableOutputDynamicTables[table->ExternalCellTag].push_back(table->ObjectId);
        });
        RegisterLockableDynamicTables(lockableOutputDynamicTables);
    } else {
        THashMap<TCellTag, std::vector<TLockableDynamicTable>> lockableOutputDynamicTables;
        ForEachLockableDynamicTable([&lockableOutputDynamicTables] (const TOutputTablePtr& table) {
            lockableOutputDynamicTables[table->ExternalCellTag].push_back(TLockableDynamicTable{
                .TableId = table->ObjectId,
                .ExternalTransactionId = table->ExternalTransactionId,
            });
        });
        LockDynamicTables(
            std::move(lockableOutputDynamicTables),
            OutputClient_->GetNativeConnection(),
            Config_->BulkInsertLockChecker,
            Logger);
    }

    CommitOutputCompletionTransaction();
    CommitDebugCompletionTransaction();
    SleepInCommitStage(EDelayInsideOperationCommitStage::Stage6);
    CommitTransactions();

    CancelableContext_->Cancel(TError(NYT::EErrorCode::Canceled, "Operation committed"));

    YT_TLOG_INFO("Results committed");
}

void TOperationControllerBase::RegisterLockableDynamicTables(
    const THashMap<TCellTag, std::vector<TTableId>>& lockableOutputDynamicTables)
{
    YT_VERIFY(Config_->RegisterLockableDynamicTables);

    if (lockableOutputDynamicTables.empty() || !OutputTransaction_) {
        return;
    }

    auto transactionCoordinatorCellTag = CellTagFromId(OutputTransaction_->GetId());
    auto channel = OutputClient_->GetMasterChannelOrThrow(
        EMasterChannelKind::Leader,
        transactionCoordinatorCellTag);
    TTransactionServiceProxy proxy(channel);

    auto req = proxy.RegisterLockableDynamicTables();

    ToProto(req->mutable_transaction_id(), OutputTransaction_->GetId());
    ToProto(req->mutable_lockable_dynamic_tables(), lockableOutputDynamicTables);

    WaitFor(req->Invoke())
        .ThrowOnError();
}

void TOperationControllerBase::CommitTransactions()
{
    YT_TLOG_INFO("Committing scheduler transactions");

    std::vector<TFuture<TTransactionCommitResult>> commitFutures;

    if (OutputTransaction_) {
        commitFutures.push_back(OutputTransaction_->Commit());
    }

    SleepInCommitStage(EDelayInsideOperationCommitStage::Stage7);

    if (DebugTransaction_) {
        commitFutures.push_back(DebugTransaction_->Commit());
    }

    WaitFor(AllSucceeded(commitFutures))
        .ThrowOnError();

    YT_TLOG_INFO("Scheduler transactions committed");

    THashSet<ITransactionPtr> abortedTransactions;
    auto abortTransaction = [&] (const ITransactionPtr& transaction) {
        if (transaction && abortedTransactions.emplace(transaction).second) {
            // Fire-and-forget.
            YT_UNUSED_FUTURE(transaction->Abort());
        }
    };
    YT_UNUSED_FUTURE(AbortInputTransactions());
    abortTransaction(AsyncTransaction_);
    abortTransaction(JournalNbdTransaction_);
}

void TOperationControllerBase::TeleportOutputChunks()
{
    if (OutputTables_.empty()) {
        return;
    }

    auto teleporter = New<TChunkTeleporter>(
        Config_->ChunkTeleporter,
        OutputClient_,
        GetCancelableInvoker(),
        OutputCompletionTransaction_->GetId(),
        Logger,
        /*useLazyTransactionExternalizationOverride*/ Config_->UseLazyTransactionExternalization);

    auto transactionId = OutputCompletionTransaction_->GetId();
    for (auto& table : OutputTables_) {
        for (const auto& [key, chunkTreeId] : table->OutputChunkTreeIds) {
            if (IsPhysicalChunkType(TypeFromId(chunkTreeId))) {
                teleporter->RegisterChunk(
                    chunkTreeId,
                    table->ExternalCellTag,
                    CellTagFromId(transactionId) == CellTagFromId(chunkTreeId)
                        ? transactionId
                        : MakeExternalizedTransactionId(transactionId, CellTagFromId(transactionId)),
                    table->ExternalTransactionId);
            }
        }
    }

    WaitFor(teleporter->Run())
        .ThrowOnError();
}

void TOperationControllerBase::VerifySortedOutput(const TOutputTablePtr& table)
{
    const auto& path = table->Path.GetPath();
    YT_TLOG_DEBUG("Sorting output chunk tree ids by boundary keys")
        .With("ChunkTreeCount", table->OutputChunkTreeIds.size())
        .With("Table", path);

    YT_VERIFY(table->TableUploadOptions.TableSchema->IsSorted());
    const auto& comparator = table->TableUploadOptions.TableSchema->ToComparator();

    std::stable_sort(
        table->OutputChunkTreeIds.begin(),
        table->OutputChunkTreeIds.end(),
        [&] (const auto& lhs, const auto& rhs) -> bool {
            auto lhsBoundaryKeys = lhs.first.AsBoundaryKeys();
            auto rhsBoundaryKeys = rhs.first.AsBoundaryKeys();
            auto minKeyResult = comparator.CompareKeys(lhsBoundaryKeys.MinKey, rhsBoundaryKeys.MinKey);
            if (minKeyResult != 0) {
                return minKeyResult < 0;
            }
            return comparator.CompareKeys(lhsBoundaryKeys.MaxKey, rhsBoundaryKeys.MaxKey) < 0;
        });

    if (!table->OutputChunkTreeIds.empty() &&
        table->TableUploadOptions.UpdateMode == EUpdateMode::Append &&
        table->LastKey)
    {
        const auto& outputMinKey = table->OutputChunkTreeIds.front().first.AsBoundaryKeys().MinKey;

        YT_TLOG_DEBUG("Comparing table last key against first chunk min key")
            .With("LastKey", table->LastKey)
            .With("MinKey", outputMinKey)
            .With("Comparator", comparator);

        int cmp = comparator.CompareKeys(outputMinKey, table->LastKey);

        if (cmp < 0) {
            THROW_ERROR_EXCEPTION(
                NTableClient::EErrorCode::SortOrderViolation,
                "Output table %v is not sorted: job outputs overlap with original table",
                table->GetPath())
                .With("table_max_key", table->LastKey)
                .With("job_output_min_key", outputMinKey)
                .With("comparator", comparator);
        }

        if (cmp == 0 && table->TableWriterOptions->ValidateUniqueKeys) {
            THROW_ERROR_EXCEPTION(
                NTableClient::EErrorCode::UniqueKeyViolation,
                "Output table %v contains duplicate keys: job outputs overlap with original table",
                table->GetPath())
                .With("table_max_key", table->LastKey)
                .With("job_output_min_key", outputMinKey)
                .With("comparator", comparator);
        }
    }

    for (auto stripes = table->OutputChunkTreeIds | std::views::elements<0>;
        const auto& [currentStripe, nextStripe] : Zip(stripes, stripes | std::views::drop(1)))
    {
        const auto& currentMaxKey = currentStripe.AsBoundaryKeys().MaxKey;
        const auto& nextMinKey = nextStripe.AsBoundaryKeys().MinKey;

        int cmp = comparator.CompareKeys(nextMinKey, currentMaxKey);

        if (cmp < 0) {
            THROW_ERROR_EXCEPTION(
                NTableClient::EErrorCode::SortOrderViolation,
                "Output table %v is not sorted: job outputs have overlapping key ranges",
                table->GetPath())
                .With("current_range_max_key", currentMaxKey)
                .With("next_range_min_key", nextMinKey)
                .With("comparator", comparator);
        }

        if (cmp == 0 && table->TableWriterOptions->ValidateUniqueKeys) {
            THROW_ERROR_EXCEPTION(
                NTableClient::EErrorCode::UniqueKeyViolation,
                "Output table %v contains duplicate keys: job outputs have overlapping key ranges",
                table->GetPath())
                .With("current_range_max_key", currentMaxKey)
                .With("next_range_min_key", nextMinKey)
                .With("comparator", comparator);
        }
    }
}


void TOperationControllerBase::AttachOutputChunks(const std::vector<TOutputTablePtr>& tableList)
{
    for (const auto& table : tableList) {
        const auto& path = table->GetPath();

        YT_TLOG_INFO("Attaching output chunks")
            .With("Path", path);

        auto channel = OutputClient_->GetMasterChannelOrThrow(
            EMasterChannelKind::Leader,
            table->ExternalCellTag);
        TChunkServiceProxy proxy(channel);

        // Split large outputs into separate requests.
        // For static tables there is always exactly one subrequest. For dynamic tables
        // there may be multiple subrequests, each corresponding to the whole tablet.
        NChunkClient::NProto::TReqAttachChunkTrees* req = nullptr;
        TChunkServiceProxy::TReqExecuteBatchPtr batchReq;

        auto flushSubrequest = [&] (bool requestStatistics) {
            if (req) {
                req->set_request_statistics(requestStatistics);
                req = nullptr;
            }
        };

        auto flushRequest = [&] (bool requestStatistics) {
            if (!batchReq) {
                return;
            }

            if (!requestStatistics && table->Dynamic) {
                YT_ASSERT(!req);
            }
            flushSubrequest(requestStatistics);

            auto batchRspOrError = WaitFor(batchReq->Invoke());
            THROW_ERROR_EXCEPTION_IF_FAILED(GetCumulativeError(batchRspOrError), "Error attaching chunks to output table %v",
                path);

            const auto& batchRsp = batchRspOrError.Value();
            const auto& subresponses = batchRsp->attach_chunk_trees_subresponses();
            if (!table->Dynamic) {
                YT_VERIFY(subresponses.size() == 1);
            }
            if (requestStatistics) {
                for (const auto& rsp : subresponses) {
                    // NB: For a static table statistics are requested only once at the end.
                    // For a dynamic table statistics are requested for each tablet separately.
                    table->DataStatistics += rsp.statistics();
                }
            }

            batchReq.Reset();
        };

        i64 currentRequestSize = 0;

        auto addChunkTree = [&] (TChunkTreeId chunkTreeId, bool isHunk = false) {
            if (batchReq && currentRequestSize >= Config_->MaxChildrenPerAttachRequest) {
                // NB: Static tables do not need statistics for intermediate requests.
                // Dynamic tables need them for each subrequest, so we ensure that
                // the whole request is flushed only when there is no opened subrequest.
                if (!table->Dynamic || !req) {
                    flushRequest(false);
                    currentRequestSize = 0;
                }
            }

            ++currentRequestSize;

            if (!req) {
                if (!batchReq) {
                    batchReq = proxy.ExecuteBatch();
                    GenerateMutationId(batchReq);
                    SetSuppressUpstreamSync(&batchReq->Header(), true);
                    // COMPAT(shakurov): prefer proto ext (above).
                    batchReq->set_suppress_upstream_sync(true);
                }
                req = batchReq->add_attach_chunk_trees_subrequests();
                ToProto(
                    req->mutable_parent_id(),
                    isHunk ? table->OutputHunkChunkListId : table->OutputChunkListId);
                if (table->Dynamic && OperationType_ != EOperationType::RemoteCopy && !table->Path.GetOutputTimestamp()) {
                    ToProto(req->mutable_transaction_id(), table->ExternalTransactionId);
                }
            }

            ToProto(req->add_child_ids(), chunkTreeId);
        };

        if (table->TableUploadOptions.TableSchema->IsSorted() && (table->Dynamic || ShouldVerifySortedOutput())) {
            // Sorted output generated by user operation requires rearranging.

            if (!table->TableUploadOptions.PartiallySorted && ShouldVerifySortedOutput()) {
                VerifySortedOutput(table);
            } else {
                YT_VERIFY(table->Dynamic);
            }

            if (!table->Dynamic) {
                for (const auto& [key, chunkTreeId] : table->OutputChunkTreeIds) {
                    addChunkTree(chunkTreeId);
                }
            } else {
                YT_VERIFY(!table->TabletChunkListIds.empty());
                YT_VERIFY(table->PivotKeys.size() == table->TabletChunkListIds.size());
                std::vector<std::vector<TChunkTreeId>> tabletChunks(table->TabletChunkListIds.size());
                std::vector<THashSet<TChunkId>> tabletHunkChunks(table->TabletChunkListIds.size());

                auto maxChunkSize = Config_->MaxUnversionedDynamicTableOutputChunkSize;
                auto maxBlockSize = Config_->MaxUnversionedDynamicTableOutputBlockSize;
                auto enableConstraintValidation = Config_->EnableDynamicTableOutputChunkConstraintValidation;
                for (const auto& chunk : table->OutputChunks) {
                    if (enableConstraintValidation && OperationType_ != EOperationType::RemoteCopy) {
                        ValidateDynamicTableOutputChunkConstraints(chunk, maxChunkSize, maxBlockSize);
                    }

                    auto chunkId  = chunk->GetChunkId();
                    auto& minKey = chunk->BoundaryKeys()->MinKey;
                    auto& maxKey = chunk->BoundaryKeys()->MaxKey;

                    i64 start = BinarySearch(0, tabletChunks.size(), [&] (size_t index) {
                        return CompareRows(table->PivotKeys[index], minKey) <= 0;
                    });
                    if (start > 0) {
                        --start;
                    }

                    i64 end = BinarySearch(0, tabletChunks.size() - 1, [&] (size_t index) {
                        return CompareRows(table->PivotKeys[index], maxKey) <= 0;
                    });

                    if (CompareRows(table->PivotKeys[end], maxKey) <= 0) {
                        ++end;
                    }

                    std::vector<TChunkId> hunkChunkIds;
                    if (chunk->CompressionDictionaryId()) {
                        YT_VERIFY(table->Schema->HasHunkColumns());
                        YT_VERIFY(!table->OutputHunkChunks.empty());
                        hunkChunkIds.push_back(*chunk->CompressionDictionaryId());
                    }

                    if (chunk->HunkChunkRefsExt()) {
                        YT_VERIFY(table->Schema->HasHunkColumns());
                        YT_VERIFY(!table->OutputHunkChunks.empty());
                        for (const auto& hunkChunkRef : chunk->HunkChunkRefsExt()->refs()) {
                            hunkChunkIds.push_back(FromProto<TChunkId>(hunkChunkRef.chunk_id()));
                            if (hunkChunkRef.has_compression_dictionary_id()) {
                                hunkChunkIds.push_back(FromProto<TChunkId>(hunkChunkRef.compression_dictionary_id()));
                            }
                        }
                    }

                    for (i64 index : std::views::iota(start, end)) {
                        tabletChunks[index].push_back(chunkId);
                        tabletHunkChunks[index].insert(hunkChunkIds.begin(), hunkChunkIds.end());
                    }
                }

                for (const auto& [index, chunks] : SEnumerate(tabletChunks)) {
                    table->OutputChunkListId = table->TabletChunkListIds[index];
                    for (auto& chunkTree : chunks) {
                        addChunkTree(chunkTree);
                    }
                    flushSubrequest(true);
                }

                if (!table->OutputHunkChunks.empty()) {
                    YT_VERIFY(table->TabletHunkChunkListIds.size() == table->TabletChunkListIds.size());
                    for (const auto& [index, chunkTrees] : SEnumerate(tabletHunkChunks)) {
                        table->OutputHunkChunkListId = table->TabletHunkChunkListIds[index];
                        for (const auto& chunkTree : chunkTrees) {
                            addChunkTree(chunkTree, /*isHunk*/ true);
                        }
                        flushSubrequest(true);
                    }
                }
            }
        } else if (IsOrderedOutputRequired()) {
            YT_TLOG_DEBUG("Sorting output chunk tree ids according to a given output order")
                .With("ChunkTreeCount", table->OutputChunkTreeIds.size())
                .With("Table", path);

            for (const auto& chunkTreeId : GetOutputChunkTreesInOrder(table)) {
                addChunkTree(chunkTreeId);
            }
        } else {
            YT_TLOG_DEBUG("Output chunks do not need to be sorted")
                .With("ChunkTreeCount", table->OutputChunkTreeIds.size())
                .With("Table", path);
            for (const auto& [key, chunkTreeId] : table->OutputChunkTreeIds) {
                YT_VERIFY(!key);
                addChunkTree(chunkTreeId);
            }
        }

        // NB: Don't forget to ask for the statistics in the last request.
        flushRequest(true);

        YT_TLOG_INFO("Output chunks attached")
            .With("Path", path)
            .With("Statistics", table->DataStatistics);
    }
}

void TOperationControllerBase::CustomCommit()
{ }

void TOperationControllerBase::EndUploadOutputTables(const std::vector<TOutputTablePtr>& tables)
{
    THashMap<TCellTag, std::vector<TOutputTablePtr>> nativeCellTagToTables;
    for (const auto& table : tables) {
        nativeCellTagToTables[CellTagFromId(table->ObjectId)].push_back(table);

        YT_TLOG_INFO("Finishing upload to output table")
            .With("Path", table->GetPath())
            .With("Schema", *table->TableUploadOptions.TableSchema);
    }

    {
        std::vector<TFuture<TObjectServiceProxy::TRspExecuteBatchPtr>> asyncResults;
        for (const auto& [nativeCellTag, tables] : nativeCellTagToTables) {
            auto proxy = CreateObjectServiceWriteProxy(OutputClient_, nativeCellTag);
            auto batchReq = proxy.ExecuteBatch();
            for (const auto& table : tables) {
                {
                    auto req = TTableYPathProxy::EndUpload(table->GetObjectIdPath());
                    SetTransactionId(req, table->UploadTransactionId);
                    GenerateMutationId(req);
                    *req->mutable_statistics() = table->DataStatistics;

                    if (!table->IsFile()) {
                        // COMPAT(h0pless): HandleOptimizeForInBeginUpload. Remove in 26.3.
                        req->set_optimize_for(ToProto(table->TableUploadOptions.OptimizeFor));

                        if (table->TableUploadOptions.ChunkFormat) {
                            req->set_chunk_format(ToProto(*table->TableUploadOptions.ChunkFormat));
                        }
                    }
                    req->set_compression_codec(ToProto(table->TableUploadOptions.CompressionCodec));
                    req->set_erasure_codec(ToProto(table->TableUploadOptions.ErasureCodec));
                    if (table->TableUploadOptions.SecurityTags) {
                        ToProto(req->mutable_security_tags()->mutable_items(), *table->TableUploadOptions.SecurityTags);
                    }
                    batchReq->AddRequest(req);
                }
            }

            asyncResults.push_back(batchReq->Invoke());
        }

        auto checkError = [] (const auto& error) {
            THROW_ERROR_EXCEPTION_IF_FAILED(error, "Error finishing upload to output tables");
        };

        auto result = WaitFor(AllSucceeded(asyncResults));
        checkError(result);

        for (const auto& batchRsp : result.Value()) {
            checkError(GetCumulativeError(batchRsp));
        }
    }

    {
        std::vector<TFuture<TObjectServiceProxy::TRspExecuteBatchPtr>> asyncResults;
        for (const auto& [nativeCellTag, tables] : nativeCellTagToTables) {
            std::vector<TOutputTablePtr> debugTables;
            for (const auto& table : tables) {
                if (table->IsDebugTable()) {
                    debugTables.push_back(table);

                    YT_TLOG_INFO("Setting custom attributes for debug output table")
                        .With("Path", table->GetPath())
                        .With("OutputType", table->OutputType);
                }
            }

            if (debugTables.empty()) {
                continue;
            }

            auto proxy = CreateObjectServiceWriteProxy(OutputClient_, nativeCellTag);
            auto batchReq = proxy.ExecuteBatch();
            for (const auto& table : debugTables) {
                {
                    auto req = TYPathProxy::Set(table->GetObjectIdPath() + "/@part_size");
                    SetTransactionId(req, GetTransactionForOutputTable(table)->GetId());
                    req->set_value(ToProto(ConvertToYsonStringNestingLimited(GetPartSize(table->OutputType))));
                    batchReq->AddRequest(req);
                }
                if (table->OutputType == EOutputTableType::Core) {
                    auto req = TYPathProxy::Set(table->GetObjectIdPath() + "/@sparse");
                    SetTransactionId(req, GetTransactionForOutputTable(table)->GetId());
                    req->set_value(ToProto(ConvertToYsonStringNestingLimited(true)));
                    batchReq->AddRequest(req);
                }
            }

            asyncResults.push_back(batchReq->Invoke());
        }

        auto checkError = [] (const auto& error) {
            THROW_ERROR_EXCEPTION_IF_FAILED(error, "Error setting custom attributes for debug output tables");
        };

        auto result = WaitFor(AllSucceeded(asyncResults));
        checkError(result);

        for (const auto& batchRsp : result.Value()) {
            checkError(GetCumulativeError(batchRsp));
        }
    }

    YT_TLOG_INFO("Upload to output tables finished");
}

void TOperationControllerBase::OnJobStarted(const TJobletPtr& joblet)
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(CancelableInvokerPool_);

    if (State_ != EControllerState::Running) {
        YT_TLOG_DEBUG("Stale job started, ignored")
            .With("JobId", joblet->JobId);
        return;
    }

    YT_TLOG_DEBUG("Job started")
        .With("JobId", joblet->JobId);

    joblet->LastActivityTime = TInstant::Now();
    joblet->TaskName = joblet->Task->GetVertexDescriptor();

    GetJobProfiler()->ProfileStartedJob(*joblet);

    YT_VERIFY(!std::exchange(joblet->JobState, EJobState::Waiting));

    if (!joblet->Revived) {
        Host_->RegisterJob(
            TStartedJobInfo{
                .JobId = joblet->JobId,
            });
    }

    IncreaseAccountResourceUsageLease(joblet->DiskRequestAccount, joblet->DiskQuota);

    ReportJobCookieToArchive(joblet);
    ReportJobCollectiveInfo(joblet);
    ReportControllerStateToArchive(joblet, EJobState::Running);
    ReportStartTimeToArchive(joblet);

    LogEventFluently(ELogEventType::JobStarted)
        .Item("job_id").Value(joblet->JobId)
        .Item("allocation_id").Value(AllocationIdFromJobId(joblet->JobId))
        .Item("operation_id").Value(OperationId_)
        .Item("resource_limits").Value(joblet->ResourceLimits)
        .Item("node_address").Value(NNodeTrackerClient::GetDefaultAddress(joblet->NodeDescriptor.Addresses))
        .Item("job_type").Value(joblet->JobType)
        .Item("task_name").Value(joblet->TaskName)
        .Item("tree_id").Value(joblet->TreeId)
        .DoIf(joblet->UserJobMonitoringDescriptor.has_value(), [&] (TFluentMap fluent) {
            fluent.Item("monitoring_descriptor").Value(ToString(*joblet->UserJobMonitoringDescriptor));
        })
        .Do([&] (TFluentMap fluent) {
            EnrichJobInfo(fluent, joblet);
        });

    LogProgress();
}

void TOperationControllerBase::InitializeHistograms()
{
    if (IsInputDataSizeHistogramSupported()) {
        EstimatedInputDataSizeHistogram_ = CreateHistogram();
        InputDataSizeHistogram_ = CreateHistogram();
    }
}

void TOperationControllerBase::AddValueToEstimatedHistogram(const TJobletPtr& joblet)
{
    if (EstimatedInputDataSizeHistogram_) {
        EstimatedInputDataSizeHistogram_->AddValue(joblet->InputStripeList->GetAggregateStatistics().DataWeight);
    }
}

void TOperationControllerBase::RemoveValueFromEstimatedHistogram(const TJobletPtr& joblet)
{
    if (EstimatedInputDataSizeHistogram_) {
        EstimatedInputDataSizeHistogram_->RemoveValue(joblet->InputStripeList->GetAggregateStatistics().DataWeight);
    }
}

void TOperationControllerBase::UpdateActualHistogram(const TCompletedJobSummary& jobSummary)
{
    if (InputDataSizeHistogram_ && jobSummary.TotalInputDataStatistics) {
        auto dataWeight = jobSummary.TotalInputDataStatistics->data_weight();
        if (dataWeight > 0) {
            InputDataSizeHistogram_->AddValue(dataWeight);
        }
    }
}

void TOperationControllerBase::InitializeSecurityTags()
{
    std::vector<TSecurityTag> inferredSecurityTags;
    auto addTags = [&] (const auto& moreTags) {
        inferredSecurityTags.insert(inferredSecurityTags.end(), moreTags.begin(), moreTags.end());
    };

    addTags(Spec_->AdditionalSecurityTags);

    for (const auto& table : InputManager_->GetInputTables()) {
        addTags(table->SecurityTags);
    }

    for (const auto& [userJobSpec, files] : UserJobFiles_) {
        for (const auto& file : files) {
            addTags(file.SecurityTags);
        }
    }

    if (BaseLayer_) {
        addTags(BaseLayer_->SecurityTags);
    }

    SortUnique(inferredSecurityTags);

    for (const auto& table : OutputTables_) {
        if (auto explicitSecurityTags = table->Path.GetSecurityTags()) {
            // TODO(babenko): audit
            YT_TLOG_INFO("Output table is assigned explicit security tags")
                .With("Path", table->GetPath())
                .With("InferredSecurityTags", inferredSecurityTags)
                .With("ExplicitSecurityTags", explicitSecurityTags);
            table->TableUploadOptions.SecurityTags = *explicitSecurityTags;
        } else {
            YT_TLOG_INFO("Output table is assigned automatically-inferred security tags")
                .With("Path", table->GetPath())
                .With("SecurityTags", inferredSecurityTags);
            table->TableUploadOptions.SecurityTags = inferredSecurityTags;
        }
    }
}

void TOperationControllerBase::ProcessJobFinishedResult(const TJobFinishedResult& result)
{
    if (!result.OperationFailedError.IsOK()) {
        OnOperationFailed(result.OperationFailedError);
    }

    for (const auto& treeId : result.NewlyBannedTreeIds) {
        MaybeBanInTentativeTree(treeId);
    }
}

bool TOperationControllerBase::OnJobCompleted(
    TJobletPtr joblet,
    std::unique_ptr<TCompletedJobSummary> jobSummary)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(Config_->JobEventsControllerQueue));

    YT_VERIFY(jobSummary);

    auto jobId = jobSummary->Id;
    const auto abandoned = jobSummary->Abandoned;

    if (!ShouldProcessJobEvents()) {
        YT_TLOG_DEBUG("Stale job completed, ignored")
            .With("JobId", jobId);
        return false;
    }

    JobAbortsUntilOperationFailure_.clear();

    YT_TLOG_DEBUG("Job completed")
        .With("JobId", jobId)
        .With("ResultSize", jobSummary->Result ? std::make_optional(jobSummary->GetJobResult().ByteSizeLong()) : std::nullopt)
        .With("Abandoned", jobSummary->Abandoned)
        .With("InterruptionReason", jobSummary->InterruptionReason)
        .With("Interruptible", joblet->JobInterruptible);

    // Testing purpose code.
    if (Config_->EnableControllerFailureSpecOption &&
        Spec_->TestingOperationOptions->ControllerFailure &&
        *Spec_->TestingOperationOptions->ControllerFailure == EControllerFailureType::ExceptionThrownInOnJobCompleted)
    {
        THROW_ERROR_EXCEPTION(NScheduler::EErrorCode::TestingError, "Testing exception");
    }

    // TODO(max42): this code is overcomplicated, rethink it.
    if (!abandoned) {
        const auto& jobResultExt = jobSummary->GetJobResultExt();
        bool restartNeeded = false;
        // TODO(max42): always send restart_needed?
        if (jobResultExt.has_restart_needed()) {
            restartNeeded = jobResultExt.restart_needed();
        } else {
            restartNeeded = jobResultExt.unread_chunk_specs_size() > 0;
        }

        if (restartNeeded) {
            if (joblet->Revived) {
                // TODO(pogorelov): Fix it, we already send it from node.
                // NB: We lose the original interrupt reason during the revival,
                // so we set it to Unknown.
                jobSummary->InterruptionReason = EInterruptionReason::Unknown;
                YT_TLOG_DEBUG("Overriding job interrupt reason due to revival")
                    .With("JobId", jobId)
                    .With("InterruptionReason", jobSummary->InterruptionReason);
            } else {
                YT_TLOG_DEBUG("Job restart is needed")
                    .With("JobId", jobId);
            }
        } else if (jobSummary->InterruptionReason != EInterruptionReason::None) {
            jobSummary->InterruptionReason = EInterruptionReason::None;
            YT_TLOG_DEBUG("Overriding job interrupt reason due to unneeded restart")
                .With("JobId", jobId)
                .With("InterruptionReason", jobSummary->InterruptionReason);
        }

        YT_VERIFY(
            (jobSummary->InterruptionReason == EInterruptionReason::None && jobResultExt.unread_chunk_specs_size() == 0) ||
            (jobSummary->InterruptionReason != EInterruptionReason::None && (
                jobResultExt.unread_chunk_specs_size() != 0 ||
                jobResultExt.restart_needed())));

        // Validate all node ids of the output chunks and populate the local node directory.
        // In case any id is not known, abort the job.
        for (const auto& chunkSpec : jobResultExt.output_chunk_specs()) {
            if (auto abortedJobSummary = RegisterOutputChunkReplicas(*jobSummary, chunkSpec)) {
                return OnJobAborted(std::move(joblet), std::move(abortedJobSummary));
            }
        }
    }

    // Controller should abort job if its competitor has already completed.
    if (auto maybeAbortReason = joblet->Task->ShouldAbortCompletingJob(joblet)) {
        YT_TLOG_DEBUG("Job is considered aborted since its competitor has already completed")
            .With("JobId", jobId);
        return OnJobAborted(std::move(joblet), CreateAbortedJobSummary(*jobSummary, *maybeAbortReason));
    }

    TJobFinishedResult taskJobResult;
    std::optional<i64> optionalRowCount;

    {
        // NB: We want to process finished job changes atomically.
        // It is needed to prevent inconsistencies of operation controller state.
        // Such inconsistencies blocks saving job results in case of operation failure
        TForbidContextSwitchGuard guard;

        // NB: We should not explicitly tell node to remove abandoned job because it may be still
        // running at the node.
        if (!abandoned) {
            CompletedJobIdsReleaseQueue_.Push(jobId);
        }

        if (jobSummary->InterruptionReason != EInterruptionReason::None) {
            ExtractInterruptDescriptor(*jobSummary, joblet);
            YT_TLOG_DEBUG("Job interrupted")
                .With("JobId", jobId)
                .With("InterruptionReason", jobSummary->InterruptionReason)
                .With("UnreadDataSliceCount", jobSummary->UnreadInputDataSlices.size())
                .With("ReadDataSliceCount", jobSummary->ReadInputDataSlices.size());
        }

        UpdateJobletFromSummary(*jobSummary, joblet);

        joblet->Task->UpdateMemoryDigests(joblet, /*resourceOverdraft*/ false);
        UpdateActualHistogram(*jobSummary);

        if (joblet->ShouldLogFinishedEvent()) {
            LogFinishedJobFluently(ELogEventType::JobCompleted, joblet, *jobSummary);
        }

        UpdateJobMetrics(joblet, *jobSummary, /*isJobFinished*/ true);
        UpdateAggregatedFinishedJobStatistics(joblet, *jobSummary);
        UpdateHighThreadCountJob(joblet, *jobSummary);

        taskJobResult = joblet->Task->OnJobCompleted(joblet, *jobSummary);

        if (!abandoned) {
            if ((JobSpecCompletedArchiveCount_ < Config_->GuaranteedArchivedJobSpecCountPerOperation ||
                jobSummary->TimeStatistics.ExecDuration.value_or(TDuration()) > Config_->MinJobDurationToArchiveJobSpec) &&
                JobSpecCompletedArchiveCount_ < Config_->MaxArchivedJobSpecCountPerOperation)
            {
                ++JobSpecCompletedArchiveCount_;
                jobSummary->ReleaseFlags.ArchiveJobSpec = true;
            }
        }

        // We want to know row count before moving jobSummary to OnJobFinished.
        if (RowCountLimitTableIndex_ && jobSummary->OutputDataStatistics) {
            optionalRowCount = VectorAtOr(*jobSummary->OutputDataStatistics, *RowCountLimitTableIndex_).row_count();
        }

        GetJobProfiler()->ProfileCompletedJob(*joblet, *jobSummary);

        OnJobFinished(std::move(jobSummary), /*retainJob*/ false);

        if (abandoned) {
            ReleaseJobs({jobId});
        }

        UnregisterJoblet(joblet);
    }

    ProcessJobFinishedResult(taskJobResult);

    UpdateTask(joblet->Task);
    LogProgress();

    if (CheckGracefullyAbortedJobsStatusReceived()) {
        // Operation failed.
        return false;
    }

    if (IsCompleted()) {
        OnOperationCompleted(/*interrupted*/ false);
        return false;
    }

    if (RowCountLimitTableIndex_ && optionalRowCount) {
        switch (joblet->JobType) {
            case EJobType::Map:
            case EJobType::OrderedMap:
            case EJobType::SortedReduce:
            case EJobType::JoinReduce:
            case EJobType::PartitionReduce:
            case EJobType::OrderedMerge:
            case EJobType::UnorderedMerge:
            case EJobType::SortedMerge:
            case EJobType::FinalSort: {
                RegisterOutputRows(*optionalRowCount, *RowCountLimitTableIndex_);
                break;
            }
            default:
                break;
        }
    }

    return true;
}

bool TOperationControllerBase::OnJobFailed(
    TJobletPtr joblet,
    std::unique_ptr<TFailedJobSummary> jobSummary)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(Config_->JobEventsControllerQueue));

    auto jobId = jobSummary->Id;

    if (!ShouldProcessJobEvents()) {
        YT_TLOG_DEBUG("Stale job failed, ignored")
            .With("JobId", jobId);
        return false;
    }

    YT_TLOG_DEBUG("Job failed")
        .With("JobId", jobId);

    JobAbortsUntilOperationFailure_.clear();

    if (Spec_->IgnoreJobFailuresAtBannedNodes && BannedNodeIds_.find(joblet->NodeDescriptor.Id) != BannedNodeIds_.end()) {
        YT_TLOG_DEBUG("Job is considered aborted since it has failed at a banned node")
            .With("JobId", jobId)
            .With("Address", NNodeTrackerClient::GetDefaultAddress(joblet->NodeDescriptor.Addresses));
        auto abortedJobSummary = CreateAbortedJobSummary(
            *jobSummary,
            EAbortReason::NodeBanned,
            TError("Job failed at a banned node"));
        return OnJobAborted(std::move(joblet), std::move(abortedJobSummary));
    }

    if (joblet->CompetitionType == EJobCompetitionType::Experiment) {
        YT_TLOG_DEBUG("Failed layer probing job is considered aborted")
            .With("JobId", jobId);
        auto abortedJobSummary = CreateAbortedJobSummary(
            *jobSummary,
            EAbortReason::JobTreatmentFailed,
            TError("Failed layer probing job is considered aborted"));
        return OnJobAborted(std::move(joblet), std::move(abortedJobSummary));
    }

    auto error = jobSummary->GetError();
    auto maybeExitCode = jobSummary->GetExitCode();

    TJobFinishedResult taskJobResult;

    {
        // NB: We want to process finished job changes atomically.
        // It is needed to prevent inconsistencies of operation controller state.
        // Such inconsistencies blocks saving job results in case of operation failure
        TForbidContextSwitchGuard guard;

        ++FailedJobCount_;
        UpdateFailedJobsExitCodeCounters(maybeExitCode);
        if (FailedJobCount_ == 1) {
            ShouldUpdateLightOperationAttributes_ = true;
            ShouldUpdateProgressAttributesInCypress_ = true;
        }

        UpdateJobletFromSummary(*jobSummary, joblet);

        LogFinishedJobFluently(ELogEventType::JobFailed, joblet, *jobSummary);

        UpdateJobMetrics(joblet, *jobSummary, /*isJobFinished*/ true);
        UpdateAggregatedFinishedJobStatistics(joblet, *jobSummary);
        UpdateHighThreadCountJob(joblet, *jobSummary);

        taskJobResult = joblet->Task->OnJobFailed(joblet, *jobSummary);

        jobSummary->ReleaseFlags.ArchiveJobSpec = true;

        GetJobProfiler()->ProfileFailedJob(*joblet, *jobSummary);

        OnJobFinished(std::move(jobSummary), /*retainJob*/ true);

        auto finallyGuard = Finally([&] {
            // TODO(pogorelov): Remove current exception checking (YT-18911).
            if (std::uncaught_exceptions() == 0 || Config_->ReleaseFailedJobOnException) {
                ReleaseJobs({jobId});
            }
        });

        UnregisterJoblet(joblet);
    }

    ProcessJobFinishedResult(taskJobResult);

    if (CheckGracefullyAbortedJobsStatusReceived()) {
        // Operation failed.
        return false;
    }

    // This failure case has highest priority for users. Therefore check must be performed as early as possible.
    if (IsJobUniquenessRequired(joblet)) {
        OnJobUniquenessViolated(TError(NScheduler::EErrorCode::OperationFailedOnJobRestart,
            "Job failed; failing operation since \"fail_on_job_restart\" option is set in operation spec or user job spec")
            .With("job_id", joblet->JobId)
            .With("reason", EFailOnJobRestartReason::JobFailed)
            .With(error));
        return false;
    }

    if (error.Attributes().Get<bool>("fatal", false)) {
        auto wrappedError = TError("Job failed with fatal error").With(error);
        OnOperationFailed(wrappedError);
        return false;
    }

    auto makeOperationFailedError = [&] (TError failureKindError) {
        failureKindError.Add("job_id", jobId);
        if (IsFailingByTimeout()) {
            return GetTimeLimitError()
                .With(std::move(failureKindError))
                .With(error);
        }
        return std::move(failureKindError).With(error);
    };

    if (int maxFailedJobCount = SpecManager_->GetSpec()->MaxFailedJobCount; FailedJobCount_ >= maxFailedJobCount) {
        OnOperationFailed(makeOperationFailedError(GetMaxFailedJobCountReachedError(maxFailedJobCount)));
        return false;
    }
    if (IsJobsFailToleranceExceeded(maybeExitCode)) {
        auto jobsFailToleranceExceededError = TError(NScheduler::EErrorCode::MaxFailedJobsLimitExceeded, "Jobs fail tolerance exceeded")
            .With("max_failed_job_count", GetMaxJobFailCountForExitCode(maybeExitCode));

        if (maybeExitCode.has_value()) {
            jobsFailToleranceExceededError
                .Add("exit_code_known", IsExitCodeKnown(*maybeExitCode))
                .Add("exit_code", *maybeExitCode);
        }

        OnOperationFailed(makeOperationFailedError(std::move(jobsFailToleranceExceededError)));
        return false;
    }

    if (Spec_->BanNodesWithFailedJobs) {
        if (BannedNodeIds_.insert(joblet->NodeDescriptor.Id).second) {
            YT_TLOG_DEBUG("Node banned due to failed job")
                .With("JobId", jobId)
                .With("NodeId", joblet->NodeDescriptor.Id)
                .With("Address", NNodeTrackerClient::GetDefaultAddress(joblet->NodeDescriptor.Addresses));
        }
    }

    if (Spec_->SuspendOnJobFailure) {
        Host_->OnOperationSuspended(TError("Job failed with error").With(error));
    }

    UpdateTask(joblet->Task);
    LogProgress();

    if (IsCompleted()) {
        OnOperationCompleted(/*interrupted*/ false);
        return false;
    }

    return true;
}

// Should not produce context switches if operation is not finished in process of the method call.
bool TOperationControllerBase::OnJobAborted(
    TJobletPtr joblet,
    std::unique_ptr<TAbortedJobSummary> jobSummary)
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(CancelableInvokerPool_);

    auto jobId = jobSummary->Id;
    auto abortReason = jobSummary->AbortReason;

    if (!ShouldProcessJobEvents()) {
        YT_TLOG_DEBUG("Stale job aborted, ignored")
            .With("JobId", jobId);
        return false;
    }

    YT_TLOG_DEBUG("Job aborted")
        .With("JobId", jobId)
        .With("AbortReason", abortReason)
        .With("JobType", joblet->JobType);

    auto error = jobSummary->Error;

    if (!error) {
        YT_TLOG_ERROR("No job error provided for aborted job")
            .With("JobId", jobId);
    }

    if (joblet->JobSpecProtoFuture) {
        joblet->JobSpecProtoFuture.Cancel(error ? *error : TError("Job aborted"));
    }

    TJobFinishedResult taskJobResult;
    std::vector<TChunkId> failedChunkIds;
    bool wasScheduled = jobSummary->Scheduled;

    {
        // NB: We want to process finished job changes atomically.
        // It is needed to prevent inconsistencies of operation controller state.
        // Such inconsistencies blocks saving job results in case of operation failure
        TForbidContextSwitchGuard guard;

        UpdateJobletFromSummary(*jobSummary, joblet);

        if (abortReason == EAbortReason::ResourceOverdraft) {
            joblet->Task->UpdateMemoryDigests(joblet, /*resourceOverdraft*/ true);
        }

        if (wasScheduled) {
            if (joblet->ShouldLogFinishedEvent()) {
                LogFinishedJobFluently(ELogEventType::JobAborted, joblet, *jobSummary)
                    .Item("reason").Value(abortReason)
                    .DoIf(jobSummary->PreemptedFor.has_value(), [&] (TFluentMap fluent) {
                        fluent.Item("preempted_for").Value(jobSummary->PreemptedFor);
                    });
            }
            UpdateAggregatedFinishedJobStatistics(joblet, *jobSummary);
            UpdateHighThreadCountJob(joblet, *jobSummary);
        }

        UpdateJobMetrics(joblet, *jobSummary, /*isJobFinished*/ true);

        if (abortReason == EAbortReason::FailedChunks) {
            const auto& jobResultExt = jobSummary->GetJobResultExt();
            failedChunkIds = FromProto<std::vector<TChunkId>>(jobResultExt.failed_chunk_ids());
            YT_TLOG_DEBUG("Job aborted because of failed chunks")
                .With("JobId", jobId)
                .With("SampleFailedChunkIds", MakeShrunkFormattableView(failedChunkIds, TDefaultFormatter(), SampleChunkIdCount));
        }
        taskJobResult = joblet->Task->OnJobAborted(joblet, *jobSummary);

        bool retainJob = (abortReason == EAbortReason::UserRequest) || WasJobGracefullyAborted(jobSummary);

        GetJobProfiler()->ProfileAbortedJob(*joblet, *jobSummary);

        OnJobFinished(std::move(jobSummary), retainJob);

        auto finallyGuard = Finally([&] {
            ReleaseJobs({jobId});
        });

        UnregisterJoblet(joblet);
    }

    ProcessJobFinishedResult(taskJobResult);

    for (auto chunkId : failedChunkIds) {
        OnChunkFailed(chunkId, jobId);
    }

    if (CheckGracefullyAbortedJobsStatusReceived()) {
        // Operation failed.
        return false;
    }

    // This failure case has highest priority for users. Therefore check must be performed as early as possible.
    if (IsJobUniquenessRequired(joblet) &&
        wasScheduled &&
        joblet->IsStarted() &&
        abortReason != EAbortReason::GetSpecFailed)
    {
        OnJobUniquenessViolated(TError(
            NScheduler::EErrorCode::OperationFailedOnJobRestart,
            "Job aborted; failing operation since \"fail_on_job_restart\" option is set in operation spec or user job spec")
            .With("job_id", joblet->JobId)
            .With("reason", EFailOnJobRestartReason::JobAborted)
            .With("job_abort_reason", abortReason));
        return false;
    }

    if (auto it = JobAbortsUntilOperationFailure_.find(abortReason); it != JobAbortsUntilOperationFailure_.end()) {
        if (--it->second == 0) {
            JobAbortsUntilOperationFailure_.clear();
            auto wrappedError = TError("Operation failed due to excessive successive job aborts");
            if (error && !error->IsOK()) {
                wrappedError.Add(std::move(*error));
            }
            OnOperationFailed(wrappedError);
            return false;
        }
    }

    if (abortReason == EAbortReason::AccountLimitExceeded) {
        Host_->OnOperationSuspended(TError("Account limit exceeded"));
    }

    UpdateTask(joblet->Task);
    LogProgress();

    if (IsCompleted()) {
        OnOperationCompleted(/*interrupted*/ false);
        return false;
    }

    return true;
}

bool TOperationControllerBase::WasJobGracefullyAborted(const std::unique_ptr<TAbortedJobSummary>& jobSummary)
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(CancelableInvokerPool_);

    if (!jobSummary->Result) {
        return false;
    }

    const auto& error = jobSummary->GetError();
    if (auto innerError = error.FindMatching(NExecNode::EErrorCode::AbortByControllerAgent)) {
        return innerError->Attributes().Get("graceful_abort", false);
    }

    return false;
}

void TOperationControllerBase::UpdatePreemptibleProgressStartTime(
    const TJobletPtr& joblet,
    const std::unique_ptr<TRunningJobSummary>& jobSummary)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(Config_->JobEventsControllerQueue));

    auto jobId = joblet->JobId;

    auto nodeJobStartTime = TInstant();

    if (auto jobStartTime = jobSummary->StartTime) {
        nodeJobStartTime = jobStartTime;
    } else if (
        const auto& timeStatistics = jobSummary->TimeStatistics;
        timeStatistics.ExecDuration ||
        timeStatistics.PrepareDuration)
    {
        auto totalDuration =
            timeStatistics.PrepareDuration.value_or(TDuration::Zero()) +
            timeStatistics.ExecDuration.value_or(TDuration::Zero());

        nodeJobStartTime = TInstant::Now() - totalDuration;
    }

    TInstant preemptibleProgressStartTime = nodeJobStartTime;
    if (jobSummary->LastProgressSaveTime.has_value()) {
        preemptibleProgressStartTime = *jobSummary->LastProgressSaveTime;
    }
    if (joblet->PreemptibleProgressStartTime < preemptibleProgressStartTime) {
        joblet->PreemptibleProgressStartTime = preemptibleProgressStartTime;
        RunningAllocationPreemptibleProgressStartTimes_[AllocationIdFromJobId(jobId)] = preemptibleProgressStartTime;

        if (jobSummary->LastProgressSaveTime.has_value()) {
            LogEventFluently(ELogEventType::ProgressSaved)
                .Item("job_id").Value(jobId)
                .Item("allocation_id").Value(AllocationIdFromJobId(jobId))
                .Item("operation_id").Value(OperationId_)
                .Item("preemptible_progress_start_time").Value(preemptibleProgressStartTime);
        }
    }
}

template <class TAllocationEvent>
void TOperationControllerBase::ProcessAllocationEvent(TAllocationEvent&& eventSummary, TStringBuf eventType)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(Config_->JobEventsControllerQueue));

    if (!ShouldProcessJobEvents()) {
        YT_TLOG_DEBUG("Stale allocation event ignored")
            .With("EventType", eventType)
            .With("AllocationId", eventSummary.Id);
        return;
    }

    auto allocationIt = AllocationMap_.find(eventSummary.Id);

    if (allocationIt == end(AllocationMap_)) {
        YT_TLOG_DEBUG("Allocation is not found; ignoring allocation event")
            .With("EventType", eventType)
            .With("EventSummary", eventSummary);
        return;
    }

    auto& allocation = allocationIt->second;

    YT_TLOG_DEBUG("Processing allocation event")
        .With("EventType", eventType)
        .With("AllocationId", eventSummary.Id)
        .With("HasActiveJob", static_cast<bool>(allocation.Joblet));

    // NB(pogorelov): Job might be not registered in job tracker (e.g. allocation not scheduled or node did not request job settlement),
    // so joblet may still be present in allocation.
    if (allocation.Joblet) {
        auto jobSummary = CreateAbortedJobSummary(allocation.Joblet->JobId, std::forward<TAllocationEvent>(eventSummary));
        OnJobAborted(allocation.Joblet, std::move(jobSummary));
    }

    if (ShouldProcessJobEvents()) {
        AllocationMap_.erase(allocationIt);
    }
}

void TOperationControllerBase::SafeOnAllocationAborted(TAbortedAllocationSummary&& abortedAllocationSummary)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(Config_->JobEventsControllerQueue));

    ProcessAllocationEvent(std::move(abortedAllocationSummary), "aborted");
}

void TOperationControllerBase::SafeOnAllocationFinished(TFinishedAllocationSummary&& finishedAllocationSummary)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(Config_->JobEventsControllerQueue));

    ProcessAllocationEvent(std::move(finishedAllocationSummary), "finished");
}

void TOperationControllerBase::OnJobRunning(
    const TJobletPtr& joblet,
    std::unique_ptr<TRunningJobSummary> jobSummary)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(Config_->JobEventsControllerQueue));

    auto jobId = jobSummary->Id;

    if (Spec_->TestingOperationOptions->CrashControllerAgent) {
        bool canCrashControllerAgent = false;
        {
            const auto& client = Host_->GetClient();
            auto proxy = CreateObjectServiceReadProxy(client, EMasterChannelKind::Cache);
            TMasterReadOptions readOptions{
                .ReadFrom = EMasterChannelKind::Cache
            };

            auto userClosure = GetSubjectClosure(
                AuthenticatedUser_,
                proxy,
                client->GetNativeConnection(),
                readOptions);

            canCrashControllerAgent = userClosure.contains(RootUserName) || userClosure.contains(SuperusersGroupName);
        }

        if (canCrashControllerAgent) {
            YT_TLOG_ERROR("Crashing controller agent");
            YT_VERIFY(false && "Crashed intentionally by spec option");
        } else {
            auto error = TError(
                "User %Qv is not a superuser but tried to crash controller agent using testing options in spec; "
                "this incident will be reported",
                AuthenticatedUser_);
            YT_TLOG_ALERT("User is not a superuser but tried to crash controller agent using testing options in spec")
                .With(error);
            THROW_ERROR_EXCEPTION(error);
        }
    }

    if (State_ != EControllerState::Running) {
        YT_TLOG_DEBUG("Stale job running event ignored because controller is not running")
            .With("JobId", jobId)
            .With("State", State_.load());
        return;
    }

    if (jobSummary->StatusTimestamp <= joblet->LastUpdateTime) {
        YT_TLOG_DEBUG("Stale job running event ignored because its timestamp is older than joblet last update time")
            .With("JobId", jobSummary->Id)
            .With("JobletLastUpdateTime", joblet->LastUpdateTime)
            .With("StatusTimestamp", jobSummary->StatusTimestamp);
        return;
    }

    UpdateJobletFromSummary(*jobSummary, joblet);

    GetJobProfiler()->ProfileRunningJob(*joblet);

    joblet->JobState = EJobState::Running;

    joblet->Task->OnJobRunning(joblet, *jobSummary);

    UpdatePreemptibleProgressStartTime(joblet, jobSummary);

    if (jobSummary->Statistics) {
        // We actually got fresh running job statistics.

        UpdateJobMetrics(joblet, *jobSummary, /*isJobFinished*/ false);
    }

    // NB(coteeq): Brief statistics have no sense unless they came from JP.
    if (jobSummary->Statistics && jobSummary->HasJobProxyStatistics) {
        TErrorOr<TBriefJobStatisticsPtr> briefStatisticsOrError;

        try {
            briefStatisticsOrError = BuildBriefStatistics(std::move(jobSummary));
        } catch (const std::exception& ex) {
            briefStatisticsOrError = TError(ex);
        }

        AnalyzeBriefStatistics(
            joblet,
            Config_->SuspiciousJobs,
            briefStatisticsOrError);
    }
}

void TOperationControllerBase::SafeAbandonJob(TJobId jobId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(Config_->JobEventsControllerQueue));

    YT_TLOG_DEBUG("Abandon job")
        .With("JobId", jobId);

    if (State_ != EControllerState::Running) {
        THROW_ERROR_EXCEPTION(
            "Operation %v is not running",
            OperationId_);
    }

    auto joblet = GetJobletOrThrow(jobId);

    switch (joblet->JobType) {
        case EJobType::Map:
        case EJobType::OrderedMap:
        case EJobType::SortedReduce:
        case EJobType::JoinReduce:
        case EJobType::PartitionMap:
        case EJobType::ReduceCombiner:
        case EJobType::PartitionReduce:
        case EJobType::Vanilla:
            break;
        default:
            THROW_ERROR_EXCEPTION(
                "Cannot abandon job %v of operation %v since it has type %Qlv",
                jobId,
                OperationId_,
                joblet->JobType);
    }

    if (!ShouldProcessJobEvents()) {
        THROW_ERROR_EXCEPTION(
            "Cannot abandon job %v of operation %v that is not running",
            jobId,
            OperationId_);
    }

    Host_->AbortJob(jobId, EAbortReason::Abandoned, /*requestNewJob*/ false);

    OnJobCompleted(std::move(joblet), CreateAbandonedJobSummary(jobId));
}

void TOperationControllerBase::SafeInterruptJobByUserRequest(TJobId jobId, TDuration timeout)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(Config_->JobEventsControllerQueue));

    YT_TLOG_DEBUG("Interrupting job")
        .With("JobId", jobId)
        .With("Timeout", timeout);

    if (State_ != EControllerState::Running) {
        THROW_ERROR_EXCEPTION(
            "Operation %v is not running",
            OperationId_);
    }

    auto joblet = GetJobletOrThrow(jobId);

    if (!joblet->JobInterruptible) {
        THROW_ERROR_EXCEPTION(
            "Cannot interrupt job %v of type %Qlv; possible causes include interruption being disabled "
            "by the operation or controller configuration, the job type not supporting interruption, "
            "or \"interruption_signal\" not being set for a vanilla job",
            jobId,
            joblet->JobType);
    }

    InterruptJob(jobId, EInterruptionReason::UserRequest, timeout);
}

void TOperationControllerBase::BuildJobAttributes(
    const TJobletPtr& joblet,
    EJobState state,
    i64 stderrSize,
    TFluentMap fluent) const
{
    YT_TLOG_DEBUG("Building job attributes");
    fluent
        .Item("job_type").Value(joblet->JobType)
        .Item("state").Value(state)
        .Item("address").Value(NNodeTrackerClient::GetDefaultAddress(joblet->NodeDescriptor.Addresses))
        .Item("addresses").Value(joblet->NodeDescriptor.Addresses)
        .Item("start_time").Value(joblet->StartTime)
        .Item("account").Value(joblet->DebugArtifactsAccount)
        .Item("progress").Value(joblet->Progress)

        // We use Int64 for `stderr_size' to be consistent with
        // compressed_data_size / uncompressed_data_size attributes.
        .Item("stderr_size").Value(stderrSize)
        .Item("brief_statistics").Value(joblet->BriefStatistics)
        .Item("statistics").Value(joblet->BuildCombinedStatistics())
        .Item("suspicious").Value(joblet->Suspicious)
        .Item("job_competition_id").Value(joblet->CompetitionIds[EJobCompetitionType::Speculative])
        .Item("probing_job_competition_id").Value(joblet->CompetitionIds[EJobCompetitionType::Probing])
        .Item("has_competitors").Value(joblet->HasCompetitors[EJobCompetitionType::Speculative])
        .Item("has_probing_competitors").Value(joblet->HasCompetitors[EJobCompetitionType::Probing])
        .Item("probing").Value(joblet->CompetitionType == EJobCompetitionType::Probing)
        .Item("speculative").Value(joblet->CompetitionType == EJobCompetitionType::Speculative)
        .Item("task_name").Value(joblet->TaskName)
        .Item("job_cookie").Value(joblet->OutputCookie)
        .DoIf(joblet->CollectiveInfo, [&] (TFluentMap fluent) {
            fluent
                .Item("collective_info").BeginMap()
                    .Item("rank").Value(joblet->CollectiveInfo.Rank)
                    .Item("collective_id").Value(joblet->CollectiveInfo.CollectiveId)
                .EndMap();
        })
        .DoIf(joblet->UserJobMonitoringDescriptor.has_value(), [&] (TFluentMap fluent) {
            fluent.Item("monitoring_descriptor").Value(ToString(*joblet->UserJobMonitoringDescriptor));
        })
        .DoIf(joblet->PredecessorType != EPredecessorType::None, [&] (TFluentMap fluent) {
            fluent
                .Item("predecessor_type").Value(joblet->PredecessorType)
                .Item("predecessor_job_id").Value(joblet->PredecessorJobId);
        })
        .Item("allocation_id").Value(AllocationIdFromJobId(joblet->JobId))
        .Do([&] (TFluentMap fluent) {
            EnrichJobInfo(fluent, joblet);
        });
}

void TOperationControllerBase::BuildFinishedJobAttributes(
    const TJobletPtr& joblet,
    TJobSummary* jobSummary,
    bool hasStderr,
    bool hasFailContext,
    TFluentMap fluent) const
{
    auto stderrSize = hasStderr
        // Report nonzero stderr size as we are sure it is saved.
        ? std::max(joblet->StderrSize, static_cast<i64>(1))
        : 0;

    i64 failContextSize = hasFailContext ? 1 : 0;

    BuildJobAttributes(joblet, jobSummary->State, stderrSize, fluent);

    bool includeError = jobSummary->State == EJobState::Failed ||
        jobSummary->State == EJobState::Aborted;
    fluent
        .Item("finish_time").Value(joblet->FinishTime)
        .DoIf(includeError, [&] (TFluentMap fluent) {
            fluent.Item("error").Value(jobSummary->GetError());
        })
        .DoIf(jobSummary->GetJobResult().HasExtension(TJobResultExt::job_result_ext),
            [&] (TFluentMap fluent)
        {
            const auto& jobResultExt = jobSummary->GetJobResultExt();
            fluent.Item("core_infos").Value(jobResultExt.core_infos());
        })
        .Item("fail_context_size").Value(failContextSize);
}

TFluentLogEvent TOperationControllerBase::LogFinishedJobFluently(
    ELogEventType eventType,
    const TJobletPtr& joblet,
    const TJobSummary& jobSummary)
{
    auto statistics = joblet->BuildCombinedStatistics();
    // Table rows cannot have top-level attributes, so we drop statistics timestamp here.
    statistics.SetTimestamp(std::nullopt);

    return LogEventFluently(eventType)
        .Item("job_id").Value(joblet->JobId)
        .Item("allocation_id").Value(AllocationIdFromJobId(joblet->JobId))
        .Item("operation_id").Value(OperationId_)
        .Item("start_time").Value(joblet->StartTime)
        .Item("finish_time").Value(joblet->FinishTime)
        .Item("waiting_for_resources_duration").Value(joblet->WaitingForResourcesDuration)
        .Item("resource_limits").Value(joblet->ResourceLimits)
        .Item("statistics").Value(statistics)
        .Item("node_address").Value(NNodeTrackerClient::GetDefaultAddress(joblet->NodeDescriptor.Addresses))
        .Item("job_type").Value(joblet->JobType)
        .Item("task_name").Value(joblet->TaskName)
        .Item("interruption_reason").Value(joblet->InterruptionReason)
        .Item("job_competition_id").Value(joblet->CompetitionIds[EJobCompetitionType::Speculative])
        .Item("probing_job_competition_id").Value(joblet->CompetitionIds[EJobCompetitionType::Probing])
        .Item("has_competitors").Value(joblet->HasCompetitors[EJobCompetitionType::Speculative])
        .Item("has_probing_competitors").Value(joblet->HasCompetitors[EJobCompetitionType::Probing])
        .Item("tree_id").Value(joblet->TreeId)
        .DoIf(joblet->PredecessorType != EPredecessorType::None, [&] (TFluentMap fluent) {
            fluent
                .Item("predecessor_type").Value(joblet->PredecessorType)
                .Item("predecessor_job_id").Value(joblet->PredecessorJobId);
        })
        .Do([&] (TFluentMap fluent) {
            EnrichJobInfo(fluent, joblet);
        })
        .OptionalItem("error", jobSummary.Error)
        .DoIf(jobSummary.Result && jobSummary.GetJobResult().HasExtension(TJobResultExt::job_result_ext), [&] (TFluentMap fluent) {
            const auto& jobResultExt = jobSummary.GetJobResultExt();
            if (jobResultExt.core_infos_size() > 0) {
                fluent.Item("core_infos").Value(jobResultExt.core_infos());
            }
        });
}

IYsonConsumer* TOperationControllerBase::GetEventLogConsumer()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return EventLogConsumer_.get();
}

const NLogging::TLogger* TOperationControllerBase::GetEventLogger()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return &ControllerEventLogger();
}

void TOperationControllerBase::OnChunkFailed(TChunkId chunkId, TJobId jobId)
{
    if (chunkId == NullChunkId) {
        YT_TLOG_WARNING("Incompatible unavailable chunk found; deprecated node version");
        return;
    }

    // Dynamic stores cannot be located by the controller, let the job do its job.
    if (IsDynamicTabletStoreType(TypeFromId(chunkId))) {
        return;
    }

    TForbidContextSwitchGuard guard;
    if (!InputManager_->OnInputChunkFailed(chunkId, jobId)) {
        YT_TLOG_DEBUG("Intermediate chunk has failed")
            .With("ChunkId", chunkId)
            .With("JobId", jobId);
        IntermediateChunkScraper_->OnChunkBecameUnavailable(chunkId);
        if (!OnIntermediateChunkUnavailable(chunkId, EChunkUnavailabilitySource::Job)) {
            return;
        }

        IntermediateChunkScraper_->Start();
    }
}

void TOperationControllerBase::SafeOnIntermediateChunkBatchLocated(
    const std::vector<TScrapedChunkInfo>& chunkBatch)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    int availableCount = 0;
    int unavailableCount = 0;
    for (const auto& chunkInfo : chunkBatch) {
        switch (chunkInfo.Availability) {
            case EChunkAvailability::Available:
                ++availableCount;
                OnIntermediateChunkAvailable(chunkInfo.ChunkId, chunkInfo.Replicas);
                break;

            case EChunkAvailability::Unavailable:
                ++unavailableCount;
                OnIntermediateChunkUnavailable(chunkInfo.ChunkId, EChunkUnavailabilitySource::Scraper);
                break;

            case EChunkAvailability::Missing:
                // We can unstage intermediate chunks (e.g. in automerge) - just skip them.
                break;
        }
    }

    YT_TLOG_DEBUG("Intermediate chunk batch has located")
        .With("ChunkBatchSize", chunkBatch.size())
        .With("AvailableCount", availableCount)
        .With("UnavailableCount", unavailableCount);
}

bool TOperationControllerBase::OnIntermediateChunkUnavailable(
    TChunkId chunkId,
    EChunkUnavailabilitySource source)
{
    auto& completedJob = GetOrCrash(ChunkOriginMap_, chunkId);

    if (!completedJob->SourceTask->IsJobOutputNeeded(completedJob)) {
        YT_TLOG_DEBUG("Ignoring unavailable intermediate chunk whose output is no longer needed")
            .With("ChunkId", chunkId)
            .With("JobId", completedJob->JobId);
        IntermediateChunkScraper_->UpdateChunkSet();
        return false;
    }

    YT_TLOG_DEBUG("Intermediate chunk is lost")
        .With("ChunkId", chunkId)
        .With("JobId", completedJob->JobId)
        .With("Restartable", completedJob->Restartable)
        .With("Suspended", completedJob->Suspended);

    // If completedJob->Restartable == false, that means that source pool/task don't support lost jobs
    // and we have to use scraper to find new replicas of intermediate chunks.

    bool shouldFail = false;
    if (!completedJob->Restartable && Spec_->UnavailableChunkTactics == EUnavailableChunkAction::Fail) {
        if (Config_->EnableChunkProbationForFailTactics) {
            bool wasOnProbation = completedJob->UnavailableChunks.contains(chunkId);
            bool confirmedByScraper = wasOnProbation && source == EChunkUnavailabilitySource::Scraper;
            shouldFail = confirmedByScraper;
        } else {
            shouldFail = true;
        }
    }

    if (shouldFail) {
        auto error = TError("Intermediate chunk is unavailable")
            .With("chunk_id", chunkId);
        OnOperationFailed(error, true);
        return false;
    }

    // If job is replayable, we don't track individual unavailable chunks,
    // since we will regenerate them all anyway.
    if (!completedJob->Restartable &&
        completedJob->UnavailableChunks.insert(chunkId).second)
    {
        ++UnavailableIntermediateChunkCount_;
    }

    if (completedJob->Suspended) {
        return false;
    }

    YT_TLOG_DEBUG("Job is lost")
        .With("Address", NNodeTrackerClient::GetDefaultAddress(completedJob->NodeDescriptor.Addresses))
        .With("JobId", completedJob->JobId)
        .With("SourceTask", completedJob->SourceTask->GetTitle())
        .With("OutputCookie", completedJob->OutputCookie)
        .With("InputCookie", completedJob->InputCookie)
        .With("Restartable", completedJob->Restartable)
        .With("ChunkId", chunkId)
        .With("UnavailableIntermediateChunkCount", UnavailableIntermediateChunkCount_);

    completedJob->Suspended = true;
    completedJob->DestinationPool->Suspend(completedJob->InputCookie);

    if (completedJob->Restartable) {
        TForbidContextSwitchGuard guard;

        completedJob->SourceTask->GetChunkPoolOutput()->Lost(completedJob->OutputCookie);
        completedJob->SourceTask->OnJobLost(completedJob, chunkId);
        UpdateTask(completedJob->SourceTask.Get());
    }

    return true;
}

void TOperationControllerBase::OnIntermediateChunkAvailable(
    TChunkId chunkId,
    const TChunkReplicaList& replicas)
{
    auto& completedJob = GetOrCrash(ChunkOriginMap_, chunkId);

    if (completedJob->Restartable || !completedJob->Suspended) {
        // Job will either be restarted or all chunks are fine.
        return;
    }

    if (completedJob->UnavailableChunks.erase(chunkId) == 1) {
        --UnavailableIntermediateChunkCount_;

        YT_TLOG_DEBUG("Unavailable intermediate chunk was found")
            .With("JobId", completedJob->JobId)
            .With("InputCookie", completedJob->InputCookie)
            .With("ChunkId", chunkId)
            .With("UnavailableIntermediateChunkCount", UnavailableIntermediateChunkCount_);

        for (auto& dataSlice : completedJob->InputStripe->DataSlices()) {
            // Intermediate chunks are always unversioned.
            auto inputChunk = dataSlice->GetSingleUnversionedChunk();
            if (inputChunk->GetChunkId() == chunkId) {
                inputChunk->SetReplicas(replicas);
            }
        }

        YT_VERIFY(
            UnavailableIntermediateChunkCount_ > 0 ||
            (UnavailableIntermediateChunkCount_ == 0 && completedJob->UnavailableChunks.empty()));
        if (completedJob->UnavailableChunks.empty()) {
            YT_TLOG_DEBUG("Found all unavailable chunks for job, job result is resumed")
                .With("JobId", completedJob->JobId)
                .With("InputCookie", completedJob->InputCookie)
                .With("UnavailableIntermediateChunkCount", UnavailableIntermediateChunkCount_);

            completedJob->Suspended = false;
            completedJob->DestinationPool->Resume(completedJob->InputCookie);

            // TODO(psushin).
            // Unfortunately we don't know what task we are resuming, so
            // we update them all.
            UpdateAllTasks();
        }
    }
}

bool TOperationControllerBase::AreForeignTablesSupported() const
{
    return false;
}

bool TOperationControllerBase::IsLegacyOutputLivePreviewSupported() const
{
    return !IsLegacyLivePreviewSuppressed_ &&
        (GetLegacyOutputLivePreviewMode() == ELegacyLivePreviewMode::DoNotCare ||
        GetLegacyOutputLivePreviewMode() == ELegacyLivePreviewMode::ExplicitlyEnabled);
}

bool TOperationControllerBase::IsOutputLivePreviewSupported() const
{
    return !OutputTables_.empty();
}

bool TOperationControllerBase::IsLegacyIntermediateLivePreviewSupported() const
{
    return !IsLegacyLivePreviewSuppressed_ &&
        (GetLegacyIntermediateLivePreviewMode() == ELegacyLivePreviewMode::DoNotCare ||
        GetLegacyIntermediateLivePreviewMode() == ELegacyLivePreviewMode::ExplicitlyEnabled);
}

bool TOperationControllerBase::IsIntermediateLivePreviewSupported() const
{
    return false;
}

TDataFlowGraph::TVertexDescriptor TOperationControllerBase::GetOutputLivePreviewVertexDescriptor() const
{
    return TDataFlowGraph::SinkDescriptor;
}

ELegacyLivePreviewMode TOperationControllerBase::GetLegacyOutputLivePreviewMode() const
{
    return ELegacyLivePreviewMode::NotSupported;
}

ELegacyLivePreviewMode TOperationControllerBase::GetLegacyIntermediateLivePreviewMode() const
{
    return ELegacyLivePreviewMode::NotSupported;
}

bool TOperationControllerBase::CheckUserTransactionAlive()
{
    if (!UserTransaction_) {
        return true;
    }

    auto result = WaitFor(UserTransaction_->Ping());
    if (result.FindMatching(NTransactionClient::EErrorCode::NoSuchTransaction)) {
        OnOperationAborted(GetUserTransactionAbortedError(UserTransaction_->GetId()));
        return false;
    }

    return true;
}

void TOperationControllerBase::OnTransactionsAborted(const std::vector<TTransactionId>& transactionIds)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    if (!CheckUserTransactionAlive()) {
        return;
    }

    DoFailOperation(
        GetSchedulerTransactionsAbortedError(transactionIds),
        /*flush*/ false);
}

TControllerTransactionIds TOperationControllerBase::GetTransactionIds()
{
    auto getId = [] (const ITransactionPtr& transaction) {
        return transaction ? transaction->GetId() : NTransactionClient::TTransactionId();
    };

    TControllerTransactionIds transactionIds;
    transactionIds.AsyncId = getId(AsyncTransaction_);
    transactionIds.JournalNbdId = getId(JournalNbdTransaction_);
    transactionIds.OutputId = getId(OutputTransaction_);
    transactionIds.DebugId = getId(DebugTransaction_);
    transactionIds.OutputCompletionId = getId(OutputCompletionTransaction_);
    transactionIds.DebugCompletionId = getId(DebugCompletionTransaction_);
    InputTransactions_->FillSchedulerTransactionIds(&transactionIds);

    return transactionIds;
}

bool TOperationControllerBase::IsInputDataSizeHistogramSupported() const
{
    return false;
}

void TOperationControllerBase::SafeTerminate(EControllerState finalState)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    YT_TLOG_INFO("Terminating operation controller");

    RemoveRemainingJobsOnOperationFinished();

    if (Spec_->TestingOperationOptions->ThrowExceptionDuringOperationAbort) {
        // NB: Task subscriptions are not finalized on test exception.
        THROW_ERROR_EXCEPTION("Test exception");
    }

    // Flush pending live preview requests before aborting the transactions they use below.
    // NB: Errors are ignored since we cannot do anything with them.
    Y_UNUSED(WaitFor(Host_->FlushOperationNode()));

    bool debugTransactionCommitted = false;

    // Skip committing anything if operation controller already tried to commit results.
    if (!CommitFinished_) {
        try {
            FinalizeSubscriptions();
        } catch (const std::exception& ex) {
            YT_TLOG_ERROR("Failed to finalize subscriptions")
                .With(ex);
        }

        try {
            FinalizeFeatures();
            CommitFeatures();
        } catch (const std::exception& ex) {
            YT_TLOG_ERROR("Failed to finalize and commit features")
                .With(ex);
        }

        std::vector<TOutputTablePtr> tables;

        if (DebugTablesReady_) {
            if (StderrTable_ && StderrTable_->IsPrepared()) {
                tables.push_back(StderrTable_);
            }
            if (CoreTable_ && CoreTable_->IsPrepared()) {
                tables.push_back(CoreTable_);
            }
        }

        if (!tables.empty()) {
            YT_VERIFY(DebugTransaction_);

            try {
                StartDebugCompletionTransaction();
                BeginUploadOutputTables(tables);
                AttachOutputChunks(tables);
                EndUploadOutputTables(tables);
                CommitDebugCompletionTransaction();

                WaitFor(DebugTransaction_->Commit())
                    .ThrowOnError();
                debugTransactionCommitted = true;
            } catch (const std::exception& ex) {
                // Bad luck we can't commit transaction.
                // Such a pity can happen for example if somebody aborted our transaction manually.
                YT_TLOG_ERROR("Failed to commit debug transaction")
                    .With(ex);
                // Intentionally do not wait for abort.
                // Transaction object may be in incorrect state, we need to abort using only transaction id.
                YT_UNUSED_FUTURE(AttachTransaction(DebugTransaction_->GetId(), Client_)->Abort());
            }
        }
    }

    std::vector<TFuture<void>> abortTransactionFutures;
    THashMap<ITransactionPtr, TFuture<void>> transactionToAbortFuture;
    auto abortTransaction = [&] (const ITransactionPtr& transaction, const NNative::IClientPtr& client, bool sync) {
        if (transaction) {
            TFuture<void> abortFuture;
            auto it = transactionToAbortFuture.find(transaction);
            if (it == transactionToAbortFuture.end()) {
                // Transaction object may be in incorrect state, we need to abort using only transaction id.
                abortFuture = AttachTransaction(transaction->GetId(), client)->Abort();
                YT_VERIFY(transactionToAbortFuture.emplace(transaction, abortFuture).second);
            } else {
                abortFuture = it->second;
            }

            if (sync) {
                abortTransactionFutures.push_back(abortFuture);
            }
        }
    };

    // NB: We do not abort input transactions synchronously since
    // some of them can belong to an unavailable remote cluster.
    // Moreover if input transaction abort failed it does not harm anything.
    YT_UNUSED_FUTURE(AbortInputTransactions());

    abortTransaction(OutputTransaction_, SchedulerOutputClient_, /*sync*/ true);
    abortTransaction(AsyncTransaction_, SchedulerClient_, /*sync*/ false);
    abortTransaction(JournalNbdTransaction_, SchedulerClient_, /*sync*/ false);
    if (!debugTransactionCommitted) {
        abortTransaction(DebugTransaction_, SchedulerClient_, /*sync*/ false);
    }

    WaitFor(AllSucceeded(abortTransactionFutures))
        .ThrowOnError();

    YT_VERIFY(finalState == EControllerState::Aborted || finalState == EControllerState::Failed);
    bool shouldBuildFinalProgress = finalState == EControllerState::Aborted && IsPrepared();
    State_ = finalState;

    if (shouldBuildFinalProgress) {
        BuildAndSaveProgress();
    }

    // Flush once more to write final brief progress in Cypress.
    FlushOperationNode(/*checkFlushResult*/ false);

    LogProgress(/*force*/ true);

    YT_TLOG_INFO("Operation controller terminated");
}

void TOperationControllerBase::SafeComplete()
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    OnOperationCompleted(true);
}

void TOperationControllerBase::CheckTimeLimit()
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    auto timeLimit = GetTimeLimit();
    if (timeLimit) {
        if (TInstant::Now() - StartTime_ > *timeLimit) {
            OnOperationTimeLimitExceeded();
        }
    }
}

void TOperationControllerBase::CheckAvailableExecNodes()
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    if (ShouldSkipSanityCheck()) {
        return;
    }

    // If no available nodes were seen then re-check all nodes on each tick.
    // After such nodes were discovered, only re-check within BannedExecNodesCheckPeriod.
    auto now = TInstant::Now();
    if (AvailableExecNodesObserved_ && now < LastAvailableExecNodesCheckTime_ + Config_->BannedExecNodesCheckPeriod) {
        return;
    }
    LastAvailableExecNodesCheckTime_ = now;

    TSchedulingTagFilter tagFilter(Spec_->SchedulingTagFilter);
    std::string observedExecNodeAddress;
    bool foundMatching = false;
    bool foundMatchingNotBanned = false;
    int nonMatchingFilterNodeCount = 0;
    THashMap<std::string, TEnumIndexedArray<EJobResourceWithDiskQuotaType, i64>> insufficientResourcesNodeCountPerTask;
    for (const auto& [_, descriptor] : GetSuitableExecNodeDescriptors()) {
        if (!descriptor->CanSchedule(tagFilter)) {
            ++nonMatchingFilterNodeCount;
            continue;
        }

        bool hasNonTrivialTasks = false;
        bool hasEnoughResources = false;
        for (const auto& task : Tasks_) {
            if (task->HasNoPendingJobs()) {
                continue;
            }
            hasNonTrivialTasks = true;

            const auto& neededResources = task->GetMinNeededResources();
            bool taskHasEnoughResources = true;
            TEnumIndexedArray<EJobResourceWithDiskQuotaType, bool> taskHasEnoughResourcesPerResource;

            auto processJobResourceType = [&] (auto resourceLimit, auto resource, EJobResourceWithDiskQuotaType type) {
                if (resource > resourceLimit) {
                    taskHasEnoughResources = false;
                } else {
                    taskHasEnoughResourcesPerResource[type] = true;
                }
            };

            #define XX(name, Name) processJobResourceType( \
                descriptor->ResourceLimits.Get##Name(), \
                neededResources.ToJobResources().Get##Name(), \
                EJobResourceWithDiskQuotaType::Name);
            ITERATE_JOB_RESOURCES(XX)
            #undef XX

            taskHasEnoughResourcesPerResource[EJobResourceWithDiskQuotaType::DiskQuota]
                = CanSatisfyDiskQuotaRequest(descriptor->DiskResources, neededResources.DiskQuota(), /*considerUsage*/ false);

            taskHasEnoughResources &= taskHasEnoughResourcesPerResource[EJobResourceWithDiskQuotaType::DiskQuota];
            hasEnoughResources |= taskHasEnoughResources;

            if (hasEnoughResources) {
                break;
            }

            for (auto resourceType : TEnumTraits<EJobResourceWithDiskQuotaType>::GetDomainValues()) {
                insufficientResourcesNodeCountPerTask[task->GetVertexDescriptor()][resourceType] +=
                    !taskHasEnoughResourcesPerResource[resourceType];
            }
        }
        if (hasNonTrivialTasks && !hasEnoughResources) {
            continue;
        }

        observedExecNodeAddress = NNodeTrackerClient::GetDefaultAddress(descriptor->Addresses);
        foundMatching = true;

        if (!BannedNodeIds_.contains(descriptor->Id)) {
            foundMatchingNotBanned = true;
            // foundMatchingNotBanned also implies foundMatching, hence we interrupt.
            break;
        }
    }

    if (foundMatching) {
        AvailableExecNodesObserved_ = true;
    }

    if (!AvailableExecNodesObserved_) {
        TStringBuilder errorMessageBuilder;
        errorMessageBuilder.AppendFormat(
            "Found no nodes with enough resources to schedule an allocation that are online in trees %v",
            GetKeys(PoolTreeControllerSettingsMap_));
        if (!tagFilter.IsEmpty()) {
            errorMessageBuilder.AppendFormat(
                " and match scheduling tag filter %Qv",
                tagFilter);
        }

        DoFailOperation(TError(
            NControllerAgent::EErrorCode::NoOnlineNodeToScheduleAllocation,
            errorMessageBuilder.Flush(),
            TError::DisableFormat)
            .With("non_matching_filter_node_count", nonMatchingFilterNodeCount)
            .With("insufficient_resources_node_count_per_task", insufficientResourcesNodeCountPerTask));
        return;
    }

    if (foundMatching && !foundMatchingNotBanned && Spec_->FailOnAllNodesBanned) {
        TStringBuilder errorMessageBuilder;
        errorMessageBuilder.AppendFormat(
            "All suitable online nodes in trees %v",
            GetKeys(PoolTreeControllerSettingsMap_));
        if (!tagFilter.IsEmpty()) {
            errorMessageBuilder.AppendFormat(
                " that match scheduling tag filter %Qv",
                tagFilter);
        }
        errorMessageBuilder.AppendString(" were banned");

        // NB(eshcherbin): This should happen always, currently this option could be the only reason to ban a node.
        if (Spec_->BanNodesWithFailedJobs) {
            errorMessageBuilder.AppendString(
                "; (\"ban_nodes_with_failed_jobs\" spec option is set, try investigating your job failures)");
        }

        DoFailOperation(TError(errorMessageBuilder.Flush(), TError::DisableFormat));
        return;
    }

    YT_TLOG_DEBUG("Available exec nodes check succeeded")
        .With("ObservedNodeAddress", observedExecNodeAddress);
}

void TOperationControllerBase::CheckMinNeededResourcesSanity()
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    if (ShouldSkipSanityCheck()) {
        return;
    }

    for (const auto& task : Tasks_) {
        if (task->HasNoPendingJobs()) {
            continue;
        }

        const auto& neededResources = task->GetMinNeededResources();
        if (!Dominates(*CachedMaxAvailableExecNodeResources_, neededResources.ToJobResources())) {
            DoFailOperation(
                TError(
                    NControllerAgent::EErrorCode::NoOnlineNodeToScheduleAllocation,
                    "No online node can satisfy the resource demand")
                    .With("task_name", task->GetTitle())
                    .With("needed_resources", neededResources.ToJobResources())
                    .With("max_available_resources", *CachedMaxAvailableExecNodeResources_));
        }
    }
}

TControllerScheduleAllocationResultPtr TOperationControllerBase::SafeScheduleAllocation(
    const TAllocationSchedulingContext& context,
    const std::string& treeId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(Config_->ScheduleAllocationControllerQueue));

    MaybeDelay(Spec_->TestingOperationOptions->ScheduleAllocationDelay);

    if (State_ != EControllerState::Running) {
        YT_TLOG_DEBUG("Stale schedule allocation attempt");
        return nullptr;
    }

    // SafeScheduleAllocation must be synchronous; context switches are prohibited.
    TForbidContextSwitchGuard contextSwitchGuard;

    auto allocationIt = EmplaceOrCrash(
        AllocationMap_,
        context.GetAllocationId(),
        TAllocation{
            .Id = context.GetAllocationId(),
            .TreeId = treeId,
        });

    auto& allocation = allocationIt->second;

    auto removeAllocationOnScheduleAllocationFailureGuard = Finally([&] {
        AllocationMap_.erase(allocationIt);
    });

    NProfiling::TWallTimer timer;
    auto scheduleAllocationResult = New<TControllerScheduleAllocationResult>();
    DoScheduleAllocation(allocation, context, treeId, scheduleAllocationResult.Get());
    auto scheduleAllocationDuration = timer.GetElapsedTime();
    if (scheduleAllocationResult->StartDescriptor) {
        AvailableExecNodesObserved_ = true;
    }
    scheduleAllocationResult->Duration = scheduleAllocationDuration;
    scheduleAllocationResult->ControllerEpoch = ControllerEpoch_;

    ScheduleAllocationStatistics_->RecordJobResult(*scheduleAllocationResult);
    scheduleAllocationResult->NextDurationEstimate = ScheduleAllocationStatistics_->SuccessfulDurationMovingAverage().GetAverage();

    auto now = NProfiling::GetCpuInstant();
    if (now > ScheduleAllocationStatisticsLogDeadline_) {
        AccountExternalScheduleAllocationFailures();

        YT_TLOG_DEBUG("Schedule allocation statistics")
            .With("Count", ScheduleAllocationStatistics_->GetCount())
            .With("TotalDuration", ScheduleAllocationStatistics_->GetTotalDuration())
            .With("SuccessfulDurationEstimate", ScheduleAllocationStatistics_->SuccessfulDurationMovingAverage().GetAverage())
            .With("FailureReasons", ScheduleAllocationStatistics_->Failed());

        ScheduleAllocationStatisticsLogDeadline_ = now + NProfiling::DurationToCpuDuration(Config_->ScheduleAllocationStatisticsLogBackoff);
    }

    if (scheduleAllocationResult->StartDescriptor) {
        removeAllocationOnScheduleAllocationFailureGuard.Release();

        Host_->RegisterAllocation(TStartedAllocationInfo{
            .AllocationId = context.GetAllocationId(),
            .NodeAddress = NNodeTrackerClient::GetDefaultAddress(context.GetNodeDescriptor().Addresses),
        });
    }

    return scheduleAllocationResult;
}

bool TOperationControllerBase::ShouldSkipScheduleAllocationRequest() const noexcept
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto now = TInstant::Now();

    bool forceLogging = LastControllerJobSchedulingThrottlingLogTime_ + Config_->ControllerThrottlingLogBackoff < now;
    if (forceLogging) {
        LastControllerJobSchedulingThrottlingLogTime_ = now;
    }

    // Check job spec limits.
    bool jobSpecThrottlingActive = false;
    {
        auto buildingJobSpecCount = BuildingJobSpecCount_.load();
        auto totalBuildingJobSpecSliceCount = TotalBuildingJobSpecSliceCount_.load();
        auto avgSliceCount = totalBuildingJobSpecSliceCount / std::max<double>(1.0, buildingJobSpecCount);
        if (Options_->ControllerBuildingJobSpecCountLimit) {
            jobSpecThrottlingActive |= buildingJobSpecCount > *Options_->ControllerBuildingJobSpecCountLimit;
        }
        if (Options_->ControllerTotalBuildingJobSpecSliceCountLimit) {
            jobSpecThrottlingActive |= totalBuildingJobSpecSliceCount > *Options_->ControllerTotalBuildingJobSpecSliceCountLimit;
        }

        if (jobSpecThrottlingActive || forceLogging) {
            YT_TLOG_DEBUG("Throttling status for building job specs")
                .With("JobSpecCount", buildingJobSpecCount)
                .With("JobSpecCountLimit", Options_->ControllerBuildingJobSpecCountLimit)
                .With("TotalJobSpecSliceCount", totalBuildingJobSpecSliceCount)
                .With("TotalJobSpecSliceCountLimit", Options_->ControllerTotalBuildingJobSpecSliceCountLimit)
                .With("AvgJobSpecSliceCount", avgSliceCount)
                .With("JobSpecThrottlingActive", jobSpecThrottlingActive);
        }
    }

    // Check schedule allocation invoker wait time.
    bool scheduleAllocationWaitTimeThrottlingActive = false;
    {
        auto scheduleAllocationInvokerStatistics = GetInvokerStatistics(Config_->ScheduleAllocationControllerQueue);
        auto scheduleAllocationWaitTime = scheduleAllocationInvokerStatistics.TotalTimeEstimate;
        bool waitTimeThrottlingActive = scheduleAllocationWaitTime > Config_->ScheduleAllocationThrottling.ScheduleAllocationTotalTimeThreshold;

        if (waitTimeThrottlingActive || forceLogging) {
            YT_TLOG_DEBUG("Throttling status for schedule allocation wait time")
                .With("ScheduleAllocationWaitTime", scheduleAllocationWaitTime)
                .With("Threshold", Config_->ScheduleAllocationThrottling.ScheduleAllocationTotalTimeThreshold)
                .With("WaitTimeThrottlingActive", waitTimeThrottlingActive);
        }
    }

    bool jobEventsWaitTimeThrottlingActive = false;
    {
        auto jobEventsInvokerStatistics = GetInvokerStatistics(Config_->JobEventsControllerQueue);
        auto jobEventsWaitTime = jobEventsInvokerStatistics.TotalTimeEstimate;
        bool waitTimeThrottlingActive = jobEventsWaitTime > Config_->ScheduleAllocationThrottling.JobEventsTotalTimeThreshold;

        if (waitTimeThrottlingActive || forceLogging) {
            YT_TLOG_DEBUG("Throttling status for job events wait time")
                .With("JobEventsWaitTime", jobEventsWaitTime)
                .With("Threshold", Config_->ScheduleAllocationThrottling.JobEventsTotalTimeThreshold)
                .With("WaitTimeThrottlingActive", waitTimeThrottlingActive);
        }
    }

    return jobSpecThrottlingActive || scheduleAllocationWaitTimeThrottlingActive || jobEventsWaitTimeThrottlingActive;
}

bool TOperationControllerBase::ShouldSkipRunningJobEvents() const noexcept
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto now = TInstant::Now();

    bool forceLogging = LastControllerJobEventThrottlingLogTime_ + Config_->ControllerThrottlingLogBackoff < now;
    if (forceLogging) {
        LastControllerJobEventThrottlingLogTime_ = now;
    }

    // Check invoker wait time.
    bool waitTimeThrottlingActive = false;
    {
        auto jobEventsInvokerStatistics = GetInvokerStatistics(Config_->JobEventsControllerQueue);
        auto jobEventsWaitTime = jobEventsInvokerStatistics.TotalTimeEstimate;
        waitTimeThrottlingActive = jobEventsWaitTime > Config_->JobEventsTotalTimeThreshold;

        if (waitTimeThrottlingActive || forceLogging) {
            YT_TLOG_DEBUG("Throttling status for job events wait time")
                .With("JobEventsWaitTime", jobEventsWaitTime)
                .With("Threshold", Config_->JobEventsTotalTimeThreshold)
                .With("WaitTimeThrottlingActive", waitTimeThrottlingActive);
        }
    }

    return waitTimeThrottlingActive;
}

void TOperationControllerBase::RecordScheduleAllocationFailure(EScheduleFailReason reason) noexcept
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    ExternalScheduleAllocationFailureCounts_[reason].fetch_add(1);
}

void TOperationControllerBase::AccountBuildingJobSpecDelta(int countDelta, i64 totalSliceCountDelta) noexcept
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    BuildingJobSpecCount_.fetch_add(countDelta);
    TotalBuildingJobSpecSliceCount_.fetch_add(totalSliceCountDelta);
}

void TOperationControllerBase::UpdateConfig(const TControllerAgentConfigPtr& config)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    if (!(config->MaxJobThreadCountFormula == Config_->MaxJobThreadCountFormula)) {
        HighThreadCountJobPerTask_.clear();
    }

    Config_ = config;

    CachedJobMetricsReportPeriodCpuDuration_.store(config->JobMetricsReportPeriod);

    RunningJobStatisticsUpdateExecutor_->SetPeriod(config->RunningJobStatisticsUpdatePeriod);
    SendRunningAllocationTimeStatisticsUpdatesExecutor_->SetPeriod(config->RunningAllocationTimeStatisticsUpdatesSendPeriod);

    ScheduleAllocationStatistics_->SetMovingAverageWindowSize(config->ScheduleAllocationStatisticsMovingAverageWindowSize);
    DiagnosableInvokerPool_->UpdateActionTimeRelevancyHalflife(config->InvokerPoolTotalTimeAggregationPeriod);
}

void TOperationControllerBase::CustomizeJoblet(const TJobletPtr& /*joblet*/, const TAllocation& /*allocation*/)
{ }

void TOperationControllerBase::CustomizeJobSpec(const TJobletPtr& joblet, TJobSpec* jobSpec) const
{
    YT_ASSERT_INVOKER_AFFINITY(JobSpecBuildInvoker_);

    auto* jobSpecExt = jobSpec->MutableExtension(TJobSpecExt::job_spec_ext);

    jobSpecExt->set_testing_options(ToProto(ConvertToYsonString(Spec_->JobTestingOptions)));

    jobSpecExt->set_enable_codegen_comparator(Spec_->EnableCodegenComparator);

    jobSpecExt->set_enable_virtual_sandbox(Spec_->EnableVirtualSandbox);

    jobSpecExt->set_disable_rbind_root_volume(Spec_->DisableRbindRootVolume);

    jobSpecExt->set_use_cluster_throttlers(Spec_->UseClusterThrottlers);

    for (auto& [clusterName, protoRemoteCluster] : *(jobSpecExt->mutable_remote_input_clusters())) {
        auto clusterConfigIt = Config_->RemoteOperations.find(clusterName);
        if (clusterConfigIt != Config_->RemoteOperations.end()) {
            const auto& networks = clusterConfigIt->second->Networks;
            if (networks) {
                ToProto(protoRemoteCluster.mutable_networks(), *networks);
            }
        }
    }

    if (OutputTransaction_) {
        ToProto(jobSpecExt->mutable_output_transaction_id(), OutputTransaction_->GetId());
    }

    if (joblet->EnabledJobProfiler) {
        auto* profiler = jobSpecExt->add_job_profilers();
        ToProto(profiler, *joblet->EnabledJobProfiler);
    }

    if (joblet->Task->GetUserJobSpec()) {
        InitUserJobSpec(
            jobSpecExt->mutable_user_job_spec(),
            joblet);
    }

    AccessControlRule_.Read(
        [&] (const auto& rule) {
            if (rule.IsAcl()) {
                jobSpecExt->set_acl(ToProto(ConvertToYsonString(rule.GetAcl())));
            } else if (rule.IsAcoName()) {
                jobSpecExt->set_aco_name(rule.GetAcoName());
            } else {
                YT_ABORT();
            }
        });

    jobSpecExt->set_estimated_job_proxy_memory(
        joblet->EstimatedResourceUsage.GetFootprintMemory() + joblet->EstimatedResourceUsage.GetJobProxyMemory());
}

void TOperationControllerBase::RegisterTask(TTaskPtr task)
{
    task->Initialize();
    task->Prepare();
    task->RegisterCounters(TotalJobCounter_);
    Tasks_.emplace_back(std::move(task));
}

void TOperationControllerBase::UpdateTask(TTask* task)
{
    if (!task) {
        return;
    }

    auto oldPendingJobCount = CachedPendingJobCount_.Load();
    auto newPendingJobCount = CachedPendingJobCount_.Load() + task->GetPendingJobCountDelta();
    CachedPendingJobCount_.Store(newPendingJobCount);

    int oldTotalJobCount = CachedTotalJobCount_;
    int newTotalJobCount = CachedTotalJobCount_ + task->GetTotalJobCountDelta();
    CachedTotalJobCount_ = newTotalJobCount;

    // First update needed resources of the task then of the operation.
    task->UpdateNeededResources();
    UpdateNeededResources();

    // TODO(max42): move this logging into pools.
    YT_TLOG_DEBUG_IF(newPendingJobCount != oldPendingJobCount || newTotalJobCount != oldTotalJobCount, "Task updated")
        .With("Task", task->GetTitle())
        .WithFormat("PendingJobCount", "%v -> %v", oldPendingJobCount, newPendingJobCount)
        .WithFormat("TotalJobCount", "%v -> %v", oldTotalJobCount, newTotalJobCount)
        .With("NeededResources", CachedNeededResources_);

    task->CheckCompleted();
}

void TOperationControllerBase::UpdateAllTasks()
{
    for (const auto& task : Tasks_) {
        UpdateTask(task.Get());
    }
}

void TOperationControllerBase::UpdateAllTasksIfNeeded()
{
    auto now = NProfiling::GetCpuInstant();
    if (now < TaskUpdateDeadline_) {
        return;
    }
    UpdateAllTasks();
    TaskUpdateDeadline_ = now + NProfiling::DurationToCpuDuration(Config_->TaskUpdatePeriod);
}

void TOperationControllerBase::ResetTaskLocalityDelays()
{
    YT_TLOG_DEBUG("Task locality delays are reset");
    for (const auto& task : Tasks_) {
        task->SetDelayedTime(std::nullopt);
    }
}

void TOperationControllerBase::DoScheduleAllocation(
    TAllocation& allocation,
    const TAllocationSchedulingContext& context,
    const std::string& treeId,
    TControllerScheduleAllocationResult* scheduleAllocationResult)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(Config_->ScheduleAllocationControllerQueue));

    if (!IsRunning()) {
        YT_TLOG_TRACE("Operation is not running, scheduling request ignored");
        scheduleAllocationResult->RecordFail(EScheduleFailReason::OperationNotRunning);
        GetScheduleJobProfiler()->ProfileScheduleJobFailure(
            allocation.TreeId,
            EScheduleFailReason::OperationNotRunning);
        return;
    }

    if (GetPendingJobCount().GetJobCountFor(treeId) == 0) {
        YT_TLOG_TRACE("No pending jobs left, scheduling request ignored");
        scheduleAllocationResult->RecordFail(EScheduleFailReason::NoPendingJobs);
        GetScheduleJobProfiler()->ProfileScheduleJobFailure(
            allocation.TreeId,
            EScheduleFailReason::NoPendingJobs);
        return;
    }

    if (BannedNodeIds_.find(context.GetNodeDescriptor().Id) != BannedNodeIds_.end()) {
        YT_TLOG_TRACE("Node is banned, scheduling request ignored");
        scheduleAllocationResult->RecordFail(EScheduleFailReason::NodeBanned);
        GetScheduleJobProfiler()->ProfileScheduleJobFailure(
            allocation.TreeId,
            EScheduleFailReason::NodeBanned);
        return;
    }

    MaybeDelay(Spec_->TestingOperationOptions->InsideScheduleAllocationDelay);

    TryScheduleFirstJob(allocation, context, scheduleAllocationResult, /*scheduleLocalJob*/ true);
    if (!scheduleAllocationResult->StartDescriptor) {
        TryScheduleFirstJob(allocation,context, scheduleAllocationResult, /*scheduleLocalJob*/ false);
    }
}

void TOperationControllerBase::TryScheduleFirstJob(
    TAllocation& allocation,
    const TAllocationSchedulingContext& context,
    TControllerScheduleAllocationResult* scheduleAllocationResult,
    bool scheduleLocalJob)
{
    if (!IsRunning()) {
        GetScheduleJobProfiler()->ProfileScheduleJobFailure(
            allocation.TreeId,
            EScheduleFailReason::OperationNotRunning);
        scheduleAllocationResult->RecordFail(EScheduleFailReason::OperationNotRunning);
        return;
    }

    for (const auto& task : Tasks_) {
        if (scheduleAllocationResult->IsScheduleStopNeeded()) {
            break;
        }

        if (context.GetRequestedTaskName() && task->GetVertexDescriptor() != *context.GetRequestedTaskName()) {
            continue;
        }

        if (auto failReason = TryScheduleJob(allocation, *task, context, scheduleLocalJob, std::nullopt)) {
            if (*failReason == EScheduleFailReason::NoPendingJobs) {
                continue;
            }

            scheduleAllocationResult->RecordFail(*failReason);

            GetScheduleJobProfiler()->ProfileScheduleJobFailure(
                allocation.TreeId,
                task->GetJobType(),
                *failReason,
                /*isJobFirst*/ true);
        } else {
            GetScheduleJobProfiler()->ProfileScheduleJobSuccess(
                allocation.TreeId,
                task->GetJobType(),
                /*isJobFirst*/ true,
                /*isLocal*/ scheduleLocalJob);

            auto startDescriptor = task->CreateAllocationStartDescriptor(
                allocation,
                /*allowIdleCpuPolicy*/ IsIdleCpuPolicyAllowedInTree(allocation.TreeId),
                *context.GetScheduleAllocationSpec());
            startDescriptor.AllocationAttributes.EnableMultipleJobs = Spec_->EnableMultipleJobsInAllocation.value_or(false);
            startDescriptor.AllocationGroupName = task->GetVertexDescriptor();
            scheduleAllocationResult->StartDescriptor.emplace(std::move(startDescriptor));

            RegisterTestingSpeculativeJobIfNeeded(*task, scheduleAllocationResult->StartDescriptor->Id);
            UpdateTask(task.Get());
            return;
        }
    }

    scheduleAllocationResult->RecordFail(EScheduleFailReason::NoCandidateTasks);
    GetScheduleJobProfiler()->ProfileScheduleJobFailure(
        allocation.TreeId,
        EScheduleFailReason::NoCandidateTasks);
}

// NB(pogorelov): This method is mvp now, it will be improved.
std::optional<EScheduleFailReason> TOperationControllerBase::TryScheduleNextJob(TAllocation& allocation, TJobId lastJobId)
{
    YT_VERIFY(IsRunning());

    TJobSchedulingContext context(
        allocation.Id,
        allocation.Resources.DiskQuota(),
        allocation.NodeDescriptor,
        allocation.PoolPath);

    YT_VERIFY(allocation.Task);

    bool scheduleLocalJob = true;
    if (auto failReason = TryScheduleJob(allocation, *allocation.Task, context, scheduleLocalJob, lastJobId)) {
        GetScheduleJobProfiler()->ProfileScheduleJobFailure(
            allocation.TreeId,
            allocation.Task->GetJobType(),
            *failReason,
            /*isJobFirst*/ false);

        auto logSettlementFailed = [&] (EScheduleFailReason reason) {
            YT_TLOG_INFO("Failed to settle new job in allocation")
                .With("AllocationId", allocation.Id)
                .With("FailReason", reason);
        };

        if (*failReason == EScheduleFailReason::NotEnoughChunkLists) {
            logSettlementFailed(*failReason);
            return failReason;
        }
        scheduleLocalJob = false;
        if (auto failReason = TryScheduleJob(allocation, *allocation.Task, context, scheduleLocalJob, lastJobId)) {
            GetScheduleJobProfiler()->ProfileScheduleJobFailure(
                allocation.TreeId,
                allocation.Task->GetJobType(),
                *failReason,
                /*isJobFirst*/ false);
            logSettlementFailed(*failReason);
            return failReason;
        }
    }

    YT_VERIFY(allocation.Joblet);

    RegisterTestingSpeculativeJobIfNeeded(*allocation.Task, allocation.Id);
    UpdateTask(allocation.Task);

    GetScheduleJobProfiler()->ProfileScheduleJobSuccess(
        allocation.TreeId,
        allocation.Task->GetJobType(),
        /*isJobFirst*/ false,
        /*isLocal*/ scheduleLocalJob);

    return std::nullopt;
}

std::optional<EScheduleFailReason> TOperationControllerBase::TryScheduleJob(
    TAllocation& allocation,
    TTask& task,
    const TSchedulingContext& context,
    bool scheduleLocalJob,
    std::optional<TJobId> previousJobId)
{
    auto nodeId = NodeIdFromAllocationId(allocation.Id);

    auto now = TInstant::Now();

    auto minNeededResources = task.GetMinNeededResources();
    if (!context.CanSatisfyDemand(minNeededResources)) {
        return EScheduleFailReason::NotEnoughResources;
    }

    auto locality = task.GetLocality(nodeId);

    if (scheduleLocalJob) {
        // Make sure that the task has positive locality.
        if (locality <= 0) {
            return EScheduleFailReason::NoLocalJobs;
        }
    } else {
        if (!task.GetDelayedTime()) {
            task.SetDelayedTime(now);
        }

        auto deadline = *task.GetDelayedTime() + task.GetLocalityTimeout();
        if (deadline > now) {
            YT_TLOG_DEBUG("Task delayed")
                .With("Task", task.GetTitle())
                .With("Deadline", deadline);
            return EScheduleFailReason::TaskDelayed;
        }
    }

    if (task.HasNoPendingJobs(allocation.TreeId)) {
        UpdateTask(&task);
        return EScheduleFailReason::NoPendingJobs;
    }

    YT_VERIFY(!previousJobId || allocation.LastJobInfo);

    YT_TLOG_DEBUG("Attempting to schedule job")
        .With("AllocationId", allocation.Id)
        .With("Kind", scheduleLocalJob ? "Local" : "NonLocal")
        .With("Task", task.GetTitle())
        .With("Context", context.ToString(GetMediumDirectory()))
        .With("Locality", locality)
        .With("PendingDataWeight", task.GetPendingDataWeight())
        .With("PendingJobCount", task.GetPendingJobCount())
        .WithIf(
            static_cast<bool>(previousJobId),
            "CompetitionType",
            allocation.LastJobInfo ? allocation.LastJobInfo->CompetitionType : std::nullopt);

    if (!HasEnoughChunkLists(task.IsStderrTableEnabled(), task.IsCoreTableEnabled(), task.IsJournalNbdEnabled())) {
        YT_TLOG_DEBUG("Job chunk list demand is not met");
        return EScheduleFailReason::NotEnoughChunkLists;
    }

    return task.TryScheduleJob(allocation, context, previousJobId, IsTreeTentative(allocation.TreeId));
}

bool TOperationControllerBase::IsTreeTentative(const std::string& treeId) const
{
    return GetOrCrash(PoolTreeControllerSettingsMap_, treeId).Tentative;
}

bool TOperationControllerBase::IsTreeProbing(const std::string& treeId) const
{
    return GetOrCrash(PoolTreeControllerSettingsMap_, treeId).Probing;
}

bool TOperationControllerBase::IsIdleCpuPolicyAllowedInTree(const std::string& treeId) const
{
    return GetOrCrash(PoolTreeControllerSettingsMap_, treeId).AllowIdleCpuPolicy;
}

void TOperationControllerBase::MaybeBanInTentativeTree(const std::string& treeId)
{
    if (!BannedTreeIds_.insert(treeId).second) {
        return;
    }

    Host_->OnOperationBannedInTentativeTree(
        treeId,
        GetAllocationIdsByTreeId(treeId));

    auto error = TError("Operation was banned from tentative tree")
        .With("tree_id", treeId);
    SetOperationAlert(EOperationAlertType::OperationBannedInTentativeTree, error);
}

TCancelableContextPtr TOperationControllerBase::GetCancelableContext() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return CancelableContext_;
}

IInvokerPtr TOperationControllerBase::GetInvoker(EOperationControllerQueue queue) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return SuspendableInvokerPool_->GetInvoker(queue);
}

IInvokerPoolPtr TOperationControllerBase::GetCancelableInvokerPool() const
{
    return CancelableInvokerPool_;
}

IInvokerPtr TOperationControllerBase::GetChunkScraperHeavyInvoker() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return ChunkScraperHeavyInvoker_;
}

IInvokerPtr TOperationControllerBase::GetCancelableInvoker(EOperationControllerQueue queue) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return CancelableInvokerPool_->GetInvoker(queue);
}

IInvokerPtr TOperationControllerBase::GetJobSpecBuildInvoker() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return JobSpecBuildInvoker_;
}

TDiagnosableInvokerPool::TInvokerStatistics TOperationControllerBase::GetInvokerStatistics(EOperationControllerQueue queue) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return DiagnosableInvokerPool_->GetInvokerStatistics(queue);
}

TFuture<void> TOperationControllerBase::Suspend()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    if (Spec_->TestingOperationOptions->DelayInsideSuspend) {
        return AllSucceeded(std::vector<TFuture<void>>{
            SuspendInvokerPool(SuspendableInvokerPool_),
            TDelayedExecutor::MakeDelayed(*Spec_->TestingOperationOptions->DelayInsideSuspend),
        });
    }

    return SuspendInvokerPool(SuspendableInvokerPool_);
}

void TOperationControllerBase::Resume()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    ResumeInvokerPool(SuspendableInvokerPool_);
}

void TOperationControllerBase::Cancel()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    CancelableContext_->Cancel(TError(NYT::EErrorCode::Canceled, "Operation controller canceled"));

    YT_TLOG_INFO("Operation controller canceled");
}

TCompositePendingJobCount TOperationControllerBase::GetPendingJobCount() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    // Avoid accessing the state while not prepared.
    if (!IsPrepared()) {
        return TCompositePendingJobCount{};
    }

    // NB: For suspended operations we still report proper pending job count
    // but zero demand.
    if (!IsRunning()) {
        return TCompositePendingJobCount{};
    }

    return CachedPendingJobCount_.Load();
}

i64 TOperationControllerBase::GetFailedJobCount() const
{
    return FailedJobCount_;
}

bool TOperationControllerBase::ShouldUpdateLightOperationAttributes() const
{
    return ShouldUpdateLightOperationAttributes_;
}

void TOperationControllerBase::SetLightOperationAttributesUpdated()
{
    ShouldUpdateLightOperationAttributes_ = false;
}

void TOperationControllerBase::UpdateNeededResources()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    TCompositeNeededResources neededResources{};
    for (const auto& task : Tasks_) {
        if (task->IsCompleted()) {
            continue;
        }

        if (!task->IsNetworkBandwidthToClustersAvailable()) {
            // Zero out needed resources if any of the tasks faces unavailable network bandwidth.
            neededResources = {};
            break;
        }

        neededResources = neededResources + task->GetNeededResources();
    }

    auto guard = WriterGuard(CachedNeededResourcesLock_);
    CachedNeededResources_ = neededResources;
    CachedNeededResources_.VerifyNonNegative();
}

void TOperationControllerBase::IncreaseAccountResourceUsageLease(const std::optional<std::string>& account, const TDiskQuota& delta)
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(CancelableInvokerPool_);

    if (!account || !EnableMasterResourceUsageAccounting_) {
        return;
    }

    auto& info = GetOrCrash(AccountResourceUsageLeaseMap_, *account);

    YT_TLOG_DEBUG("Increasing account resource usage lease")
        .With("Account", account)
        .With("CurrentDiskQuota", info.DiskQuota)
        .With("Delta", delta);

    info.DiskQuota += delta;
    YT_VERIFY(!info.DiskQuota.DiskSpaceWithoutMedium.has_value());
}

void TOperationControllerBase::UpdateAccountResourceUsageLeases()
{
    for (const auto& [account, info] : AccountResourceUsageLeaseMap_) {
        auto it = LastUpdatedAccountResourceUsageLeaseMap_.find(account);
        if (it != LastUpdatedAccountResourceUsageLeaseMap_.end() && info.DiskQuota == it->second.DiskQuota) {
            continue;
        }

        LastUpdatedAccountResourceUsageLeaseMap_[account] = info;

        auto error = WaitFor(Host_->UpdateAccountResourceUsageLease(info.LeaseId, info.DiskQuota));
        if (!error.IsOK()) {
            if (!CheckUserTransactionAlive()) {
                return;
            }

            if (error.FindMatching(NSecurityClient::EErrorCode::AccountLimitExceeded) ||
                error.FindMatching(NSecurityClient::EErrorCode::AuthorizationError) ||
                error.FindMatching(NYTree::EErrorCode::ResolveError) ||
                error.FindMatching(NObjectClient::EErrorCode::InactiveObjectLifeStage))
            {
                DoFailOperation(
                    TError("Failed to update account usage lease")
                        .With("account", account)
                        .With("lease_id", info.LeaseId)
                        .With("operation_id", OperationId_)
                        .With("resource_usage", info.DiskQuota)
                        .With(error));
            } else {
                Host_->Disconnect(
                    TError("Failed to update account usage lease")
                        .With("account", account)
                        .With("lease_id", info.LeaseId)
                        .With("operation_id", OperationId_)
                        .With("resource_usage", info.DiskQuota)
                        .With(error));
            }
            return;
        }
        YT_TLOG_DEBUG("Account resource usage lease updated")
            .With("Account", account)
            .With("LeaseId", info.LeaseId)
            .With("DiskQuota", info.DiskQuota);
    }
}

TCompositeNeededResources TOperationControllerBase::GetNeededResources() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    // NB(pogorelov): This check give us happens-before relation with restoring resources without taking a lock in Revive().
    if (State_ != EControllerState::Running) {
        return TCompositeNeededResources{};
    }

    auto guard = ReaderGuard(CachedNeededResourcesLock_);
    return CachedNeededResources_;
}

TAllocationGroupResourcesMap TOperationControllerBase::GetGroupedNeededResources() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return CachedGroupedNeededResources_.Load();
}

void TOperationControllerBase::SafeUpdateGroupedNeededResources()
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    TAllocationGroupResourcesMap groupedNeededResources;
    for (const auto& task : Tasks_) {
        if (task->HasNoPendingJobs()) {
            UpdateTask(task.Get());
            continue;
        }

        const auto& taskName = task->GetVertexDescriptor();

        TAllocationGroupResources allocationGroupResources;
        try {
            allocationGroupResources = {
                .MinNeededResources = task->GetMinNeededResources(),
                .AllocationCount = task->GetPendingJobCountWithSlowStart().DefaultCount,
            };
        } catch (const std::exception& ex) {
            auto error = TError("Failed to update minimum needed resources or pending job count")
                .With("task", taskName)
                .With(ex);
            DoFailOperation(error);
            return;
        }

        YT_TLOG_DEBUG("Updated allocation group needed resources")
            .With("Task", taskName)
            .With("AllocationGroupResources", allocationGroupResources);

        EmplaceOrCrash(groupedNeededResources, taskName, std::move(allocationGroupResources));
    }

    CachedGroupedNeededResources_.Store(std::move(groupedNeededResources));
}

TControllerEpoch TOperationControllerBase::GetControllerEpoch() const
{
    return ControllerEpoch_;
}

void TOperationControllerBase::FlushOperationNode(bool checkFlushResult)
{
    YT_TLOG_DEBUG("Flushing operation node");
    // Some statistics are reported only on operation end so
    // we need to synchronously check everything and set
    // appropriate alerts before flushing operation node.
    // Flush of newly calculated statistics is guaranteed by OnOperationFailed.
    AlertManager_->Analyze();

    auto flushResult = WaitFor(Host_->FlushOperationNode());
    if (checkFlushResult && !flushResult.IsOK()) {
        // We do not want to complete operation if progress flush has failed.
        DoFailOperation(flushResult, /*flush*/ false);
    }

    YT_TLOG_DEBUG("Operation node flushed");
}

void TOperationControllerBase::OnOperationCompleted(bool interrupted)
{
    // This can happen if operation failed during completion in derived class (e.g. SortController).
    if (IsFinished()) {
        return;
    }

    State_ = EControllerState::Completed;

    if (auto simpleSpec = DynamicPointerCast<TSimpleOperationSpecBase>(Spec_);
        !interrupted && simpleSpec && simpleSpec->CompressedDataSizePerJob)
    {
        constexpr int EstimationInaccuracyThreshold = 2;

        i64 actualCompressedData = [&] {
            struct TInputCompressedDataSizeCollector final
                : public TDataFlowGraphVisitor
            {
                i64 InputCompressedDataSize = 0;

                void VisitEdge(
                    const TDataFlowGraph::TVertexDescriptor& from,
                    const TDataFlowGraph::TVertexDescriptor& /*to*/,
                    const NChunkClient::NProto::TDataStatistics& /*jobDataStatistics*/,
                    const NChunkClient::NProto::TDataStatistics& teleportDataStatistics) override
                {
                    if (from == TDataFlowGraph::SourceDescriptor) {
                        InputCompressedDataSize += teleportDataStatistics.compressed_data_size();
                    }
                }
            };

            TInputCompressedDataSizeCollector collector;
            DataFlowGraph_->Traverse(&collector);
            return collector.InputCompressedDataSize;
        }();


        if (EstimatedInputStatistics_->CompressedDataSize > EstimationInaccuracyThreshold * actualCompressedData ||
            EstimatedInputStatistics_->CompressedDataSize * EstimationInaccuracyThreshold < actualCompressedData)
        {
            SetOperationAlert(
                EOperationAlertType::InaccuratelyEstimatedCompressedDataSize,
                TError("Compressed data size estimation is not accurate; "
                    "use fetcher with \"mode=from_nodes\" to get more accurate job slicing")
                    .With("estimated_compressed_data_size", EstimatedInputStatistics_->CompressedDataSize)
                    .With("actual_compressed_data_size", actualCompressedData));
        }
    }

    GetCancelableInvoker()->Invoke(
        BIND([this, this_ = MakeStrong(this), interrupted] {
            auto safeAssertionsGuard = CreateSafeAssertionGuard();
            try {
                AbortAllJoblets(EAbortReason::OperationCompleted, /*honestly*/ true);

                if (interrupted && AutoMergeTask_ && Spec_->AutoMerge->EnableTeleportRemainingChunks) {
                    AutoMergeTask_->TeleportRemainingChunks();
                }

                BuildAndSaveProgress();
                FlushOperationNode(/*checkFlushResult*/ true);

                LogProgress(/*force*/ true);

                Host_->OnOperationCompleted();
            } catch (const TAssertionFailedException& ex) {
                RecordAssertionFailure(ex);
                Error_ = MakeControllerCrashError(ex, OperationId_);
                State_ = EControllerState::Failed;
                Host_->OnOperationFailed(Error_);
            } catch (const std::exception& ex) {
                // NB(coteeq): Nothing we can do about it. Agent should've been disconnected from master.
                YT_TLOG_WARNING("Failed to complete operation")
                    .With(ex);
            }
        }));
}

void TOperationControllerBase::OnOperationFailed(const TError& error, bool flush, bool abortAllJoblets)
{
    YT_UNUSED_FUTURE(BIND(&TOperationControllerBase::DoFailOperation, MakeStrong(this))
        .AsyncVia(GetCancelableInvoker())
        .Run(error, flush, abortAllJoblets));
}

void TOperationControllerBase::DoFailOperation(const TError& error, bool flush, bool abortAllJoblets)
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(InvokerPool_);

    if (auto delay = Spec_->TestingOperationOptions->FailOperationDelay; delay) {
        Sleep(*delay);
    }

    WaitFor(BIND([=, this, this_ = MakeStrong(this)] {
        YT_TLOG_DEBUG("Operation controller failed")
            .With("Flush", flush)
            .With(error);

        // During operation failing job aborting can lead to another operation fail, we don't want to invoke it twice.
        if (IsFinished()) {
            return;
        }

        State_ = EControllerState::Failed;

        if (abortAllJoblets) {
            AbortAllJoblets(EAbortReason::OperationFailed, /*honestly*/ true);
        }

        for (const auto& task : Tasks_) {
            task->StopTiming();
        }

        BuildAndSaveProgress();
        LogProgress(/*force*/ true);

        if (flush) {
            // NB: Error ignored since we cannot do anything with it.
            FlushOperationNode(/*checkFlushResult*/ false);
        }

        Error_ = error;

        YT_TLOG_DEBUG("Notifying host about operation controller failure");
        Host_->OnOperationFailed(error);
        YT_TLOG_DEBUG("Host notified about operation controller failure");
    })
        .AsyncVia(GetInvoker())
        .Run()
        .ToUncancelable())
        .ThrowOnError();
}

void TOperationControllerBase::OnOperationAborted(const TError& error)
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(CancelableInvokerPool_);

    // Cf. OnOperationFailed.
    if (IsFinished()) {
        return;
    }

    State_ = EControllerState::Aborted;

    Host_->OnOperationAborted(error);
}

std::optional<TDuration> TOperationControllerBase::GetTimeLimit() const
{
    auto timeLimit = Config_->OperationTimeLimit;
    if (Spec_->TimeLimit) {
        timeLimit = Spec_->TimeLimit;
    }
    return timeLimit;
}

TError TOperationControllerBase::GetTimeLimitError() const
{
    return TError("Operation is running for too long, aborted")
        .With("time_limit", GetTimeLimit());
}

void TOperationControllerBase::OnOperationTimeLimitExceeded()
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    if (State_ != EControllerState::Running) {
        YT_TLOG_DEBUG("Attempt to report time limit expiration of an operation which is not running")
            .With("State", State_.load());
        return;
    }

    OperationTimedOut_ = true;

    YT_TLOG_DEBUG("Operation timed out");

    GracefullyFailOperation(GetTimeLimitError());
}

bool TOperationControllerBase::HasJobUniquenessRequirements() const
{
    return NControllers::HasJobUniquenessRequirements(Spec_, GetUserJobSpecs());
}

bool TOperationControllerBase::IsJobUniquenessRequired(const TJobletPtr& joblet) const
{
    const auto& userJobSpec = joblet->Task->GetUserJobSpec();
    return Spec_->FailOnJobRestart || (userJobSpec && userJobSpec->FailOnJobRestart);
}

void TOperationControllerBase::OnJobUniquenessViolated(TError error)
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(CancelableInvokerPool_);

    GracefullyFailOperation(std::move(error));
}

void TOperationControllerBase::GracefullyFailOperation(TError error)
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(CancelableInvokerPool_);

    if (State_ != EControllerState::Running) {
        YT_TLOG_DEBUG("Attempt to gracefully fail operation which is not running")
            .With("State", State_.load());

        return;
    }

    State_ = EControllerState::Failing;

    YT_TLOG_INFO("Operation gracefully failing");

    bool hasJobsToFail = false;

    struct TJobsToAbort {
        TJobId JobId;
        EJobType JobType;
    };

    std::vector<TJobsToAbort> jobsToAbort;
    jobsToAbort.reserve(size(AllocationMap_));
    for (const auto& [_, allocation] : AllocationMap_) {
        if (!allocation.Joblet) {
            continue;
        }
        const auto& joblet = allocation.Joblet;
        jobsToAbort.push_back({joblet->JobId, joblet->JobType});
    }

    for (const auto& [jobId, jobType] : jobsToAbort) {
        switch (jobType) {
            // TODO(ignat): YT-11247, add helper with list of job types with user code.
            case EJobType::Map:
            case EJobType::OrderedMap:
            case EJobType::SortedReduce:
            case EJobType::JoinReduce:
            case EJobType::PartitionMap:
            case EJobType::ReduceCombiner:
            case EJobType::PartitionReduce:
            case EJobType::Vanilla:
                hasJobsToFail = true;
                Host_->RequestJobGracefulAbort(jobId, EAbortReason::OperationFailed);
                break;
            default:
                AbortJob(jobId, EAbortReason::OperationFailed);
        }
    }

    if (hasJobsToFail) {
        YT_TLOG_DEBUG("Postpone operation failure to handle failed jobs");
        OperationFailError_ = error;
        GracefulAbortTimeoutFailureCookie_ = TDelayedExecutor::Submit(
            BIND(
                &TOperationControllerBase::DoFailOperation,
                MakeWeak(this),
                Passed(std::move(error)),
                /*flush*/ true,
                /*abortAllJoblets*/ true),
            Spec_->TimeLimitJobFailTimeout,
            GetCancelableInvoker());
    } else {
        DoFailOperation(error, /*flush*/ true);
    }
}

bool TOperationControllerBase::CheckGracefullyAbortedJobsStatusReceived()
{
    if (IsFailing() && RunningJobCount_ == 0) {
        OnOperationFailed(OperationFailError_, /*flush*/ true);
        return true;
    }

    return false;
}

const std::vector<TOutputStreamDescriptorPtr>& TOperationControllerBase::GetStandardStreamDescriptors() const
{
    return StandardStreamDescriptors_;
}

void TOperationControllerBase::InitializeStandardStreamDescriptors()
{
    StandardStreamDescriptors_.clear();
    StandardStreamDescriptors_.reserve(OutputTables_.size());
    for (const auto& [index, outputTable] : SEnumerate(OutputTables_)) {
        const auto& descriptor = StandardStreamDescriptors_.emplace_back(
            outputTable->GetStreamDescriptorTemplate(index)->Clone());
        descriptor->DestinationPool = GetSink();
        descriptor->LivePreviewIndex = index;
        descriptor->TargetDescriptor = TDataFlowGraph::SinkDescriptor;
        descriptor->StreamChunkPoolIndex = index;
    }
}

void TOperationControllerBase::AddChunksToUnstageList(const std::vector<TInputChunkPtr>& chunks)
{
    std::vector<TChunkId> chunkIds;
    for (const auto& chunk : chunks) {
        auto it = LivePreviewChunks_.find(chunk);
        YT_VERIFY(it != LivePreviewChunks_.end());
        auto livePreviewDescriptor = it->second;
        auto result = DataFlowGraph_->TryUnregisterLivePreviewChunk(
            livePreviewDescriptor.VertexDescriptor,
            livePreviewDescriptor.LivePreviewIndex,
            chunk);
        if (!result.IsOK()) {
            static constexpr auto Message = "Error unregistering a chunk from a live preview";
            auto tableName = "output_" + ToString(it->second.LivePreviewIndex);
            if (Config_->FailOperationOnErrorsInLivePreview) {
                THROW_ERROR_EXCEPTION(Message)
                    .With("table_name", tableName)
                    .With("chunk_id", chunk->GetChunkId());
            }
            YT_TLOG_WARNING(Message)
                .With("TableName", tableName)
                .With("ChunkId", chunk->GetChunkId())
                .With(result);
        }
        chunkIds.push_back(chunk->GetChunkId());
        YT_TLOG_DEBUG("Releasing intermediate chunk")
            .With("ChunkId", chunk->GetChunkId())
            .With("VertexDescriptor", livePreviewDescriptor.VertexDescriptor)
            .With("LivePreviewIndex", livePreviewDescriptor.LivePreviewIndex);
        LivePreviewChunks_.erase(it);
    }
    Host_->AddChunkTreesToUnstageList(chunkIds, /*recursive*/ false);
}

void TOperationControllerBase::ProcessSafeException(const std::exception& ex)
{
    YT_TLOG_ERROR("Failing operation after unhandled exception")
        .With(ex);

    auto error = TError("Exception thrown in operation controller that led to operation failure")
        .With(ex);

    OnOperationFailed(error, /*flush*/ false, /*abortAllJoblets*/ false);
}

void TOperationControllerBase::RecordAssertionFailure(const TAssertionFailedException& ex)
{
    TControllerAgentCounterManager::Get()->IncrementAssertionsFailed(OperationType_);

    YT_TLOG_ERROR("Operation controller crashed")
        .With("FailedCondition", ex.GetExpression())
        .With("StackTrace", ex.GetStackTrace())
        .With("CorePath", ex.GetCorePath());
}

void TOperationControllerBase::ProcessSafeException(const TAssertionFailedException& ex)
{
    RecordAssertionFailure(ex);
    auto error = MakeControllerCrashError(ex, OperationId_);

    OnOperationFailed(error, /*flush*/ false, /*abortAllJoblets*/ false);
}

void TOperationControllerBase::SafeInvokeSafely(std::function<void()> closure)
{
    closure();
}

void TOperationControllerBase::OnJobFinished(std::unique_ptr<TJobSummary> summary, bool retainJob)
{
    auto jobId = summary->Id;

    auto joblet = GetJoblet(jobId);
    if (!joblet->IsStarted()) {
        if (joblet->Revived) {
            // A revived job that was not marked started in the snapshot may have
            // actually started after the snapshot was built. Job tracker revives
            // such a job, so it must be explicitly released once it finishes.
            JobIdToReleaseFlags_.emplace(jobId, summary->ReleaseFlags);
        }
        return;
    }

    bool hasStderr = false;
    bool hasFailContext = false;
    int coreInfoCount = 0;

    if (summary->Result) {
        const auto& jobResultExtension = summary->GetJobResult().GetExtension(TJobResultExt::job_result_ext);

        if (jobResultExtension.has_has_stderr()) {
            hasStderr = jobResultExtension.has_stderr();
        } else {
            auto stderrChunkId = FromProto<TChunkId>(jobResultExtension.stderr_chunk_id());
            if (stderrChunkId) {
                Host_->AddChunkTreesToUnstageList({stderrChunkId}, /*recursive*/ false);
            }
            hasStderr = static_cast<bool>(stderrChunkId);
        }

        if (jobResultExtension.has_has_fail_context()) {
            hasFailContext = jobResultExtension.has_fail_context();
        } else {
            auto failContextChunkId = FromProto<TChunkId>(jobResultExtension.fail_context_chunk_id());
            hasFailContext = static_cast<bool>(failContextChunkId);
        }

        coreInfoCount = jobResultExtension.core_infos().size();
    }

    ReportControllerStateToArchive(joblet, summary->State);
    ReportFinishTimeToArchive(joblet);
    ReportErrorToArchive(joblet, summary->Error);

    bool shouldRetainJob =
        (retainJob && RetainedJobCount_ < Config_->MaxRetainedJobsPerOperation) ||
        (hasStderr && RetainedJobWithStderrCount_ < Spec_->MaxStderrCount) ||
        (coreInfoCount > 0 && RetainedJobsCoreInfoCount_ + coreInfoCount <= Spec_->MaxCoreInfoCount);

    auto releaseJobFlags = summary->ReleaseFlags;
    if (hasStderr && shouldRetainJob) {
        releaseJobFlags.ArchiveStderr = true;
        // Job spec is necessary for ACL checks for stderr.
        releaseJobFlags.ArchiveJobSpec = true;
    }
    if (hasFailContext && shouldRetainJob) {
        releaseJobFlags.ArchiveFailContext = true;
        // Job spec is necessary for ACL checks for fail context.
        releaseJobFlags.ArchiveJobSpec = true;
    }
    releaseJobFlags.ArchiveProfile = true;

    // TODO(gritukan, prime): This is always true.
    if (releaseJobFlags.IsNonTrivial()) {
        JobIdToReleaseFlags_.emplace(jobId, releaseJobFlags);
    }

    if (shouldRetainJob) {
        auto attributesFragment = BuildYsonStringFluently<EYsonType::MapFragment>()
            .Do([&] (TFluentMap fluent) {
                BuildFinishedJobAttributes(
                    joblet,
                    summary.get(),
                    hasStderr,
                    hasFailContext,
                    fluent);
            })
            .Finish();

        {
            auto attributes = BuildYsonStringFluently()
                .DoMap([&] (TFluentMap fluent) {
                    fluent.GetConsumer()->OnRaw(attributesFragment);
                });
            RetainedFinishedJobs_.emplace_back(jobId, std::move(attributes));
        }

        if (hasStderr) {
            ++RetainedJobWithStderrCount_;
        }
        if (retainJob) {
            ++RetainedJobCount_;
        }
        RetainedJobsCoreInfoCount_ += coreInfoCount;
    }

    if (joblet->IsStarted()) {
        IncreaseAccountResourceUsageLease(joblet->DiskRequestAccount, -joblet->DiskQuota);
    }
}

bool TOperationControllerBase::IsPrepared() const
{
    return State_ != EControllerState::Preparing;
}

bool TOperationControllerBase::IsRunning() const
{
    return State_ == EControllerState::Running;
}

bool TOperationControllerBase::IsFailing() const
{
    return State_ == EControllerState::Failing;
}

bool TOperationControllerBase::IsFailingByTimeout() const
{
    return IsFailing() && OperationTimedOut_;
}

bool TOperationControllerBase::IsFinished() const
{
    return State_ == EControllerState::Completed ||
        State_ == EControllerState::Failed ||
        State_ == EControllerState::Aborted;
}

std::pair<ITransactionPtr, std::string> TOperationControllerBase::GetIntermediateMediumTransaction()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return {nullptr, {}};
}

void TOperationControllerBase::UpdateIntermediateMediumUsage(i64 /*usage*/)
{
    YT_UNIMPLEMENTED();
}

const std::vector<std::string>& TOperationControllerBase::GetOffloadingPoolTrees()
{
    if (!OffloadingPoolTreeIds_) {
        OffloadingPoolTreeIds_.emplace();
        for (const auto& [poolTree, settings]: PoolTreeControllerSettingsMap_) {
            if (settings.Offloading) {
                OffloadingPoolTreeIds_->push_back(poolTree);
            }
        }
    }
    return *OffloadingPoolTreeIds_;
}

void TOperationControllerBase::InitializeJobExperiment()
{
    if (Spec_->JobExperiment) {
        if (TLayerJobExperiment::IsEnabled(Spec_, GetUserJobSpecs())) {
            YT_VERIFY(BaseLayer_.has_value());
            JobExperiment_ = New<TLayerJobExperiment>(
                *Spec_->DefaultBaseLayerPath,
                *BaseLayer_,
                Config_->EnableBypassArtifactCache,
                Logger);
        } else if (TMtnJobExperiment::IsEnabled(Spec_, GetUserJobSpecs())) {
            JobExperiment_ = New<TMtnJobExperiment>(
                Host_->GetClient(),
                GetAuthenticatedUser(),
                *Spec_->JobExperiment->NetworkProject,
                Logger);
        }
    }
}

TJobExperimentBasePtr TOperationControllerBase::GetJobExperiment()
{
    return JobExperiment_;
}

std::expected<TJobId, EScheduleFailReason> TOperationControllerBase::GenerateJobId(NScheduler::TAllocationId allocationId, TJobId previousJobId)
{
    auto jobIdGuid = previousJobId ? previousJobId.Underlying() : allocationId.Underlying();

    int currentJobCount = jobIdGuid.Parts32[0] >> 24;

    jobIdGuid.Parts32[0] += 1 << 24;

    if (jobIdGuid.Parts32[0] >> 24 == 0 ||
        currentJobCount >= Config_->AllocationJobCountLimit.value_or(
            std::numeric_limits<decltype(Config_->AllocationJobCountLimit)::value_type>::max()))
    {
        YT_TLOG_DEBUG("Allocation job count reached limit")
            .With("JobCount", currentJobCount)
            .With("AllocationId", allocationId)
            .With("PreviousJobId", previousJobId);
        return std::unexpected(EScheduleFailReason::AllocationJobCountReachedLimit);
    }

    YT_TLOG_DEBUG("Generating new job id")
        .With("JobId", jobIdGuid)
        .With("AllocationId", allocationId)
        .With("PreviousJobId", previousJobId);

    return TJobId(jobIdGuid);
}

TJobletPtr TOperationControllerBase::CreateJoblet(
    TTask* task,
    TJobId jobId,
    std::string treeId,
    int taskJobIndex,
    std::optional<std::string> poolPath,
    bool treeIsTentative)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto joblet = New<TJoblet>(task, NextJobIndex(), taskJobIndex, std::move(treeId), treeIsTentative);

    joblet->StartTime = TInstant::Now();
    joblet->JobId = jobId;
    joblet->PoolPath = std::move(poolPath);

    return joblet;
}

std::shared_ptr<const THashMap<TClusterName, bool>> TOperationControllerBase::GetClusterToNetworkBandwidthAvailability() const
{
    return Host_->GetClusterToNetworkBandwidthAvailability();
}

bool TOperationControllerBase::IsNetworkBandwidthAvailable(const TClusterName& clusterName) const
{
    return Host_->IsNetworkBandwidthAvailable(clusterName);
}

void TOperationControllerBase::SubscribeToClusterNetworkBandwidthAvailabilityUpdated(
        const TClusterName& clusterName,
        const TCallback<void()>& callback) const
{
    Host_->SubscribeToClusterNetworkBandwidthAvailabilityUpdated(clusterName, callback);
}

void TOperationControllerBase::UnsubscribeFromClusterNetworkBandwidthAvailabilityUpdated(
        const TClusterName& clusterName,
        const TCallback<void()>& callback) const
{
    Host_->UnsubscribeFromClusterNetworkBandwidthAvailabilityUpdated(clusterName, callback);
}

TJobFailsTolerancePtr TOperationControllerBase::GetJobFailsTolerance() const
{
    return Config_->EnableJobFailsTolerance
        ? Spec_->JobFailsTolerance
        : TJobFailsTolerancePtr{};
}

bool TOperationControllerBase::IsExitCodeKnown(int exitCode) const
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(Config_->JobEventsControllerQueue));

    auto jobFailsTolerance = GetJobFailsTolerance();

    if (!jobFailsTolerance) {
        return false;
    }

    return jobFailsTolerance->MaxFailsPerKnownExitCode.contains(exitCode);
}

int TOperationControllerBase::GetMaxJobFailCountForExitCode(std::optional<int> maybeExitCode)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(Config_->JobEventsControllerQueue));

    auto jobFailsTolerance = GetJobFailsTolerance();

    YT_VERIFY(jobFailsTolerance);
    if (!maybeExitCode.has_value()) {
        return jobFailsTolerance->MaxFailsNoExitCode;
    }

    return IsExitCodeKnown(*maybeExitCode)
        ? jobFailsTolerance->MaxFailsPerKnownExitCode[*maybeExitCode]
        : jobFailsTolerance->MaxFailsUnknownExitCode;
}

bool TOperationControllerBase::IsJobsFailToleranceExceeded(std::optional<int> maybeExitCode)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(Config_->JobEventsControllerQueue));

    const auto& jobFailsTolerance = GetJobFailsTolerance();

    if (!jobFailsTolerance) {
        return false;
    }

    if (!maybeExitCode.has_value()) {
        return NoExitCodeFailCount_ >= jobFailsTolerance->MaxFailsNoExitCode;
    }

    auto exitCode = maybeExitCode.value();

    if (!IsExitCodeKnown(exitCode)) {
        return UnknownExitCodeFailCount_ >= jobFailsTolerance->MaxFailsUnknownExitCode;
    }

    return FailCountsPerKnownExitCode_[exitCode] >= jobFailsTolerance->MaxFailsPerKnownExitCode[exitCode];
}

void TOperationControllerBase::UpdateFailedJobsExitCodeCounters(std::optional<int> maybeExitCode)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(Config_->JobEventsControllerQueue));

    const auto& jobFailsTolerance = GetJobFailsTolerance();

    if (!jobFailsTolerance) {
        return;
    }

    if (!maybeExitCode.has_value()) {
        ++NoExitCodeFailCount_;
        return;
    }
    auto exitCode = maybeExitCode.value();

    if (!IsExitCodeKnown(exitCode)) {
        ++UnknownExitCodeFailCount_;
        return;
    }

    ++FailCountsPerKnownExitCode_[exitCode];
}

bool TOperationControllerBase::IsJobIdEarlier(TJobId lhs, TJobId rhs) noexcept
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    YT_VERIFY(AllocationIdFromJobId(lhs) == AllocationIdFromJobId(rhs));

    return lhs.Underlying().Parts32[0] < rhs.Underlying().Parts32[0];
}

TJobId TOperationControllerBase::GetLaterJobId(TJobId lhs, TJobId rhs) noexcept
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    if (IsJobIdEarlier(lhs, rhs)) {
        return rhs;
    }
    return lhs;
}

void TOperationControllerBase::AsyncAbortJob(TJobId jobId, EAbortReason abortReason)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    GetCancelableInvoker(Config_->JobEventsControllerQueue)->Invoke(
        BIND(
            &TOperationControllerBase::AbortJob,
            MakeWeak(this),
            jobId,
            abortReason));
}

void TOperationControllerBase::SafeAbortJobByJobTracker(TJobId jobId, EAbortReason abortReason)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(Config_->JobEventsControllerQueue));

    auto joblet = FindJoblet(jobId);

    if (!joblet) {
        YT_TLOG_DEBUG("Ignore stale job abort request from job tracker")
            .With("JobId", jobId)
            .With("AbortReason", abortReason);

        return;
    }

    YT_TLOG_DEBUG("Aborting job by job tracker request")
        .With("JobId", jobId);

    DoAbortJob(std::move(joblet), abortReason, /*requestJobTrackerJobAbortion*/ false, /*force*/ false);
}

void TOperationControllerBase::SuppressLivePreviewIfNeeded()
{
    if (GetLegacyOutputLivePreviewMode() == ELegacyLivePreviewMode::NotSupported &&
        GetLegacyIntermediateLivePreviewMode() == ELegacyLivePreviewMode::NotSupported)
    {
        YT_TLOG_INFO("Legacy live preview is not supported for this operation");
        return;
    }

    std::vector<TError> suppressionErrors;

    const auto& connection = Host_->GetClient()->GetNativeConnection();
    for (const auto& table : OutputTables_) {
        if (table->Dynamic) {
            suppressionErrors.push_back(TError("Output table %v is dynamic", table->Path));
            break;
        }
    }

    for (const auto& table : OutputTables_) {
        if (table->ExternalCellTag == connection->GetPrimaryMasterCellTag() &&
            !connection->GetSecondaryMasterCellTags().empty())
        {
            suppressionErrors.push_back(TError(
                "Output table %v is non-external and cluster is multicell",
                table->Path));
            break;
        }
    }

    // TODO(ifsmirnov): YT-11498. This is not the suppression you are looking for.
    for (const auto& table : InputManager_->GetInputTables()) {
        if (table->Schema->HasNontrivialSchemaModification()) {
            suppressionErrors.push_back(TError(
                "Input table %v has non-trivial schema modification",
                table->Path));
            break;
        }
    }

    if (GetLegacyOutputLivePreviewMode() == ELegacyLivePreviewMode::DoNotCare ||
        GetLegacyIntermediateLivePreviewMode() == ELegacyLivePreviewMode::DoNotCare)
    {
        // Some live preview normally should appear, but user did not request anything explicitly.
        // We should check if user is not in legacy live preview blacklist in order to inform him
        // if he is in a blacklist.
        if (NRe2::TRe2::FullMatch(
            re2::StringPiece(AuthenticatedUser_),
            *Config_->LegacyLivePreviewUserBlacklist))
        {
            suppressionErrors.push_back(TError(
                "User %Qv belongs to legacy live preview suppression blacklist; in order "
                "to overcome this suppression reason, explicitly specify enable_legacy_live_preview = %%true "
                "in operation spec", AuthenticatedUser_)
                    .With(
                        "legacy_live_preview_blacklist_regex",
                        Config_->LegacyLivePreviewUserBlacklist->pattern()));
        }
    }

    if (IntermediateOutputCellTagList_.size() != 1 && IsLegacyIntermediateLivePreviewSupported() && suppressionErrors.empty()) {
        suppressionErrors.push_back(TError(
            "Legacy live preview appears to have been disabled in the controller agents config when the operation started"));
    }

    IsLegacyLivePreviewSuppressed_ = !suppressionErrors.empty();
    if (IsLegacyLivePreviewSuppressed_) {
        auto combinedSuppressionError = TError("Legacy live preview is suppressed due to the following reasons")
            .With(suppressionErrors)
            .With("output_live_preview_mode", GetLegacyOutputLivePreviewMode())
            .With("intermediate_live_preview_mode", GetLegacyIntermediateLivePreviewMode());
        YT_TLOG_INFO("Suppressing live preview due to some reasons")
            .With("CombinedError", combinedSuppressionError);
        SetOperationAlert(EOperationAlertType::LegacyLivePreviewSuppressed, combinedSuppressionError);
    } else {
        YT_TLOG_INFO("Legacy live preview is not suppressed");
    }
}

void TOperationControllerBase::CreateLivePreviewTables()
{
    const auto& client = Host_->GetClient();
    auto connection = client->GetNativeConnection();

    const bool isLegacyIntermediateLivePreviewSupported = IsLegacyIntermediateLivePreviewSupported();

    TSerializableAccessControlList legacyIntermediateLivePreviewAcl;
    if (isLegacyIntermediateLivePreviewSupported) {
        legacyIntermediateLivePreviewAcl = AccessControlRule_.Load().GetOrLookupAcl(Client_);
    }

    // NB: Use root credentials.
    auto proxy = CreateObjectServiceWriteProxy(client);
    auto batchReq = proxy.ExecuteBatch();

    auto addRequest = [&] (
        const NYPath::TYPath& path,
        TCellTag cellTag,
        int replicationFactor,
        NCompression::ECodec compressionCodec,
        const std::optional<std::string>& account,
        const std::string& key,
        const TYsonString& acl,
        const TTableSchemaPtr& schema)
    {
        if (!AsyncTransaction_) {
            YT_TLOG_INFO("Creating transaction required for the legacy live preview")
                .With("Type", ETransactionType::Async);
            AsyncTransaction_ = WaitFor(StartTransaction(ETransactionType::Async, Client_))
                .ValueOrThrow();
        }

        auto req = TCypressYPathProxy::Create(path);
        req->set_type(ToProto(EObjectType::Table));
        req->set_ignore_existing(true);

        const auto nestingLevelLimit = Host_
            ->GetClient()
            ->GetNativeConnection()
            ->GetConfig()
            ->CypressWriteYsonNestingLevelLimit;
        auto attributes = CreateEphemeralAttributes(nestingLevelLimit);
        attributes->Set("replication_factor", replicationFactor);
        // Does this affect anything or is this for viewing only? Should we set the 'media' ('primary_medium') property?
        attributes->Set("compression_codec", compressionCodec);
        if (cellTag == connection->GetPrimaryMasterCellTag()) {
            attributes->Set("external", false);
        } else {
            attributes->Set("external", true);
            attributes->Set("external_cell_tag", cellTag);
        }
        attributes->Set("acl", acl);
        attributes->Set("inherit_acl", false);
        if (schema) {
            attributes->Set("schema", *schema);
        }
        if (account) {
            attributes->Set("account", *account);
        }

        ToProto(req->mutable_node_attributes(), *attributes);
        GenerateMutationId(req);
        SetTransactionId(req, AsyncTransaction_->GetId());

        batchReq->AddRequest(req, key);
    };

    if (IsLegacyOutputLivePreviewSupported()) {
        YT_TLOG_INFO("Creating live preview for output tables");

        for (const auto& [index, table] : SEnumerate(OutputTables_)) {
            auto path = GetOperationPath(OperationId_) + "/output_" + ToString(index);
            addRequest(
                path,
                table->ExternalCellTag,
                table->TableWriterOptions->ReplicationFactor,
                table->TableWriterOptions->CompressionCodec,
                table->TableWriterOptions->Account,
                "create_output",
                table->EffectiveAcl,
                table->TableUploadOptions.TableSchema.Get());
        }
    }

    for (const auto& [index, table] : SEnumerate(OutputTables_)) {
        RegisterLivePreviewTable("output_" + ToString(index), table);
    }

    if (StderrTable_) {
        YT_TLOG_INFO("Creating live preview for stderr table");

        auto name = "stderr";
        auto path = GetOperationPath(OperationId_) + "/" + name;

        RegisterLivePreviewTable(name, StderrTable_);

        addRequest(
            path,
            StderrTable_->ExternalCellTag,
            StderrTable_->TableWriterOptions->ReplicationFactor,
            StderrTable_->TableWriterOptions->CompressionCodec,
            /*account*/ std::nullopt,
            "create_stderr",
            StderrTable_->EffectiveAcl,
            StderrTable_->TableUploadOptions.TableSchema.Get());
    }

    if (IsIntermediateLivePreviewSupported()) {
        auto name = "intermediate";
        IntermediateTable_->LivePreviewTableName = name;
        (*LivePreviews_)[name] = New<TLivePreview>(
            New<TTableSchema>(),
            OutputNodeDirectory_,
            Logger,
            OperationId_,
            name);
    }

    if (CoreTable_) {
        RegisterLivePreviewTable("core", CoreTable_);
    }

    if (isLegacyIntermediateLivePreviewSupported) {
        YT_TLOG_INFO("Creating live preview for intermediate table");

        auto path = GetOperationPath(OperationId_) + "/intermediate";

        auto intermediateDataAcl = MakeOperationArtifactAcl(legacyIntermediateLivePreviewAcl);
        if (Config_->AllowUsersGroupReadIntermediateData) {
            intermediateDataAcl.Entries.emplace_back(
                ESecurityAction::Allow,
                std::vector<std::string>{UsersGroupName},
                EPermissionSet(EPermission::Read));
        }

        YT_VERIFY(IntermediateOutputCellTagList_.size() == 1);
        addRequest(
            path,
            IntermediateOutputCellTagList_.front(),
            1,
            Spec_->IntermediateCompressionCodec,
            Spec_->IntermediateDataAccount,
            "create_intermediate",
            ConvertToYsonStringNestingLimited(intermediateDataAcl),
            nullptr);
    }

    auto batchRspOrError = WaitFor(batchReq->Invoke());
    THROW_ERROR_EXCEPTION_IF_FAILED(GetCumulativeError(batchRspOrError), "Error creating live preview tables");
    const auto& batchRsp = batchRspOrError.Value();

    auto handleResponse = [&] (TLivePreviewTableBase& table, const TCypressYPathProxy::TRspCreatePtr& rsp) {
        table.LivePreviewTableId = FromProto<NCypressClient::TNodeId>(rsp->node_id());
    };

    if (IsLegacyOutputLivePreviewSupported()) {
        auto rspsOrError = batchRsp->GetResponses<TCypressYPathProxy::TRspCreate>("create_output");
        YT_VERIFY(rspsOrError.size() == OutputTables_.size());

        for (const auto& [table, rspOrError] : Zip(OutputTables_, rspsOrError)) {
            handleResponse(*table, rspOrError.Value());
        }

        YT_TLOG_INFO("Live preview for output tables created");
    }

    if (StderrTable_) {
        auto rsp = batchRsp->GetResponse<TCypressYPathProxy::TRspCreate>("create_stderr");
        handleResponse(*StderrTable_, rsp.Value());

        YT_TLOG_INFO("Live preview for stderr table created");
    }

    if (IsLegacyIntermediateLivePreviewSupported()) {
        auto rsp = batchRsp->GetResponse<TCypressYPathProxy::TRspCreate>("create_intermediate");
        handleResponse(*IntermediateTable_, rsp.Value());

        YT_TLOG_INFO("Live preview for intermediate table created");
    }
}

void TOperationControllerBase::SafeOnJobInfoReceivedFromNode(std::unique_ptr<TJobSummary> jobSummary)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(Config_->JobEventsControllerQueue));

    auto jobId = jobSummary->Id;

    YT_TLOG_DEBUG("Job info received from node")
        .With("JobId", jobId)
        .With("JobState", jobSummary->State)
        .With("HasStatistics", static_cast<bool>(jobSummary->Statistics))
        .With("FinishTime", jobSummary->FinishTime);

    auto joblet = FindJoblet(jobId);

    if (!joblet) {
        YT_TLOG_DEBUG("Received job info for unknown job")
            .With("JobId", jobId);
        return;
    }

    if (!joblet->IsStarted()) {
        YT_VERIFY(joblet->Revived);

        YT_TLOG_DEBUG("Received revived job info for job that is not marked started in snapshot; processing job start")
            .With("JobId", jobId)
            .With("JobState", jobSummary->State);

        OnJobStarted(joblet);
    }

    joblet->JobSpecProtoFuture.Reset();

    switch (jobSummary->State) {
        case EJobState::Waiting:
            return;
        case EJobState::Running:
            OnJobRunning(
                joblet,
                SummaryCast<TRunningJobSummary>(std::move(jobSummary)));
            return;
        case EJobState::Completed:
            OnJobCompleted(
                std::move(joblet),
                SummaryCast<TCompletedJobSummary>(std::move(jobSummary)));
            return;
        case EJobState::Failed:
            OnJobFailed(
                std::move(joblet),
                SummaryCast<TFailedJobSummary>(std::move(jobSummary)));
            return;
        case EJobState::Aborted:
            OnJobAborted(
                std::move(joblet),
                SummaryCast<TAbortedJobSummary>(std::move(jobSummary)));
            return;
        default:
            YT_ABORT();
    }
}

void TOperationControllerBase::ValidateInputTablesTypes() const
{
    for (const auto& table : InputManager_->GetInputTables()) {
        if (table->Type != EObjectType::Table) {
            THROW_ERROR_EXCEPTION("Object %v has invalid type: expected %Qlv, actual %Qlv",
                table->GetPath(),
                EObjectType::Table,
                table->Type);
        }
    }
}

void TOperationControllerBase::ValidateUpdatingTablesTypes() const
{
    for (const auto& table : UpdatingTables_) {
        if (table->Type != EObjectType::Table) {
            THROW_ERROR_EXCEPTION("Object %v has invalid type: expected %Qlv, actual %Qlv",
                table->GetPath(),
                EObjectType::Table,
                table->Type);
        }
    }
}

EObjectType TOperationControllerBase::GetOutputTableDesiredType() const
{
    return EObjectType::Table;
}

void TOperationControllerBase::ForEachLockableDynamicTable(const std::function<void(const TOutputTablePtr&)>& handler)
{
    if (auto explicitOption = Spec_->LockOutputDynamicTables) {
        if (!*explicitOption) {
            YT_TLOG_DEBUG("Will not lock output dynamic tables since locking is disabled in spec");
            return;
        }
    } else {
        if (Spec_->Atomicity == EAtomicity::None && !Config_->LockNonAtomicOutputDynamicTables) {
            YT_TLOG_DEBUG("Will not lock output tables with atomicity \"none\"");
            return;
        }
    }

    if (OperationType_ == EOperationType::RemoteCopy) {
        YT_TLOG_DEBUG("Will not lock output tables since operation is remote copy");
        return;
    }

    for (const auto& table : UpdatingTables_) {
        if (table->Dynamic && !table->Path.GetOutputTimestamp()) {
            handler(table);
        }
    }
}

void TOperationControllerBase::ValidateOutputDynamicTablesAllowed() const
{
    if (Config_->EnableBulkInsertForEveryone ||
        OperationType_ == EOperationType::RemoteCopy ||
        Spec_->AllowOutputDynamicTables ||
        IsBulkInsertAllowedForUser(AuthenticatedUser_, OutputClient_))
    {
        return;
    }

    THROW_ERROR_EXCEPTION(
        "Dynamic output table detected. Please read the \"Bulk insert\" "
        "article in the documenation before running the operation. In the "
        "article you will find a flag to suppress this error and several "
        "hints about operations with dynamic output tables.");
}

void TOperationControllerBase::GetOutputTablesSchema()
{
    YT_TLOG_INFO("Getting output tables schema");

    auto proxy = CreateObjectServiceReadProxy(OutputClient_, EMasterChannelKind::Follower);
    auto batchReq = proxy.ExecuteBatch();

    static const auto AttributeKeys = [] {
        return ConcatVectors(
            GetTableUploadOptionsAttributeKeys(),
            std::vector<std::string>{
                "schema_id",
                "secondary_indices",
            });
    }();

    YT_TLOG_DEBUG("Fetching output tables schema information from primary cell");

    for (const auto& table : UpdatingTables_) {
        auto req = TTableYPathProxy::Get(table->GetObjectIdPath() + "/@");
        ToProto(req->mutable_attributes()->mutable_keys(), AttributeKeys);
        req->Tag() = table;
        SetTransactionId(req, GetTransactionForOutputTable(table)->GetId());
        batchReq->AddRequest(req);
    }

    auto batchRspOrError = WaitFor(batchReq->Invoke());
    THROW_ERROR_EXCEPTION_IF_FAILED(GetCumulativeError(batchRspOrError), "Error getting attributes of output tables from native cell");
    const auto& batchRsp = batchRspOrError.Value();

    THashMap<TOutputTablePtr, IAttributeDictionaryPtr> tableAttributes;
    auto rspsOrError = batchRsp->GetResponses<TTableYPathProxy::TRspGet>();
    for (const auto& rspOrError : rspsOrError) {
        const auto& rsp = rspOrError.Value();

        auto table = std::any_cast<TOutputTablePtr>(rsp->Tag());
        auto attributes = ConvertToAttributes(TYsonString(rsp->value()));
        tableAttributes.emplace(std::move(table), std::move(attributes));
    }

    YT_TLOG_DEBUG("Finished fetching output tables schema information from primary cell");

    bool needFetchSchemas = !UpdatingTables_.empty() && !UpdatingTables_[0]->IsFile();
    if (needFetchSchemas) {
        // Fetch the schemas based on schema IDs. We didn't fetch the schemas initially to allow deduplication
        // if there are multiple tables sharing same schema.
        for (const auto& [table, attributes] : tableAttributes) {
            table->SchemaId = attributes->Get<TGuid>("schema_id");
        }

        FetchTableSchemas(
            OutputClient_,
            UpdatingTables_);
    }

    for (const auto& [table, attributes] : tableAttributes) {
        const auto& path = table->Path;

        if (table->IsFile()) {
            table->TableUploadOptions = GetFileUploadOptions(path, *attributes);
            continue;
        }
        table->Dynamic = attributes->Get<bool>("dynamic");
        table->TableUploadOptions = GetTableUploadOptions(
            path,
            *attributes,
            table->Schema,
            0); // Here we assume zero row count, we will do additional check later.

        // Will be used by AddOutputTableSpecs.
        table->TableUploadOptions.SchemaId = table->SchemaId;

        if (table->Dynamic) {
            if (!table->TableUploadOptions.TableSchema->IsSorted()) {
                THROW_ERROR_EXCEPTION("Only sorted dynamic table can be updated")
                    .With("table_path", path);
            }

            ValidateOutputDynamicTablesAllowed();

            using TSecondaryIndicesAttribute = THashMap<TObjectId, NYTree::INodePtr>;
            auto secondaryIndices = attributes->Find<TSecondaryIndicesAttribute>("secondary_indices");
            if (secondaryIndices && Spec_->UpdateSecondaryIndex) {
                auto keyView = std::views::keys(*secondaryIndices);
                THROW_ERROR_EXCEPTION("Bulk insert into an indexed table is not supported at the moment")
                    .With("table_path", path)
                    .With("secondary_index_ids", std::vector<TObjectId>(keyView.begin(), keyView.end()));
            }
        }

        if (path.GetOutputTimestamp()) {
            if (table->Dynamic && table->TableUploadOptions.SchemaModification != ETableSchemaModification::None) {
                THROW_ERROR_EXCEPTION("Cannot set \"output_timestamp\" attribute to the dynamic table with nontrivial schema modification");
            }
            auto outputTimestamp = *path.GetOutputTimestamp();
            if (outputTimestamp < MinTimestamp || outputTimestamp > MaxTimestamp) {
                THROW_ERROR_EXCEPTION("Attribute \"output_timestamp\" value is out of range [%v, %v]",
                    MinTimestamp,
                    MaxTimestamp)
                    .With("output_timestamp", outputTimestamp)
                    .With("table_path", path);
            }

            table->Timestamp = outputTimestamp;
        } else {
            // TODO(savrus): I would like to see commit ts here. But as for now, start ts suffices.
            table->Timestamp = GetTransactionForOutputTable(table)->GetStartTimestamp();
        }

        // NB(psushin): This option must be set before PrepareOutputTables call.
        table->TableWriterOptions->EvaluateComputedColumns = table->TableUploadOptions.TableSchema->HasMaterializedComputedColumns();

        table->TableWriterOptions->SchemaModification = table->TableUploadOptions.SchemaModification;

        table->TableWriterOptions->VersionedWriteOptions = table->TableUploadOptions.VersionedWriteOptions;

        YT_TLOG_DEBUG("Received output table schema")
            .With("Path", path)
            .With("Schema", *table->TableUploadOptions.TableSchema)
            .With("SchemaId", table->TableUploadOptions.SchemaId)
            .With("SchemaMode", table->TableUploadOptions.SchemaMode)
            .With("LockMode", table->TableUploadOptions.LockMode);
    }

    if (StderrTable_) {
        StderrTable_->TableUploadOptions.TableSchema = GetStderrBlobTableSchema().ToTableSchema();
        StderrTable_->TableUploadOptions.SchemaMode = ETableSchemaMode::Strong;
        if (StderrTable_->TableUploadOptions.UpdateMode == EUpdateMode::Append) {
            THROW_ERROR_EXCEPTION("Cannot write stderr table in append mode");
        }
        if (StderrTable_->Dynamic) {
            THROW_ERROR_EXCEPTION("Stderr table cannot be dynamic")
                .With("table_path", StderrTable_->Path);
        }
    }

    if (CoreTable_) {
        CoreTable_->TableUploadOptions.TableSchema = GetCoreBlobTableSchema().ToTableSchema();
        CoreTable_->TableUploadOptions.SchemaMode = ETableSchemaMode::Strong;
        if (CoreTable_->TableUploadOptions.UpdateMode == EUpdateMode::Append) {
            THROW_ERROR_EXCEPTION("Cannot write core table in append mode");
        }
        if (CoreTable_->Dynamic) {
            THROW_ERROR_EXCEPTION("Core table cannot be dynamic")
                .With("table_path", CoreTable_->Path);
        }
    }
}

void TOperationControllerBase::PrepareInputTables()
{
    if (!AreForeignTablesSupported()) {
        for (const auto& table : InputManager_->GetInputTables()) {
            if (table->IsForeign()) {
                THROW_ERROR_EXCEPTION("Foreign tables are not supported in %Qlv operation", OperationType_)
                    .With("foreign_table", table->GetPath());
            }
        }
    }
}

void TOperationControllerBase::PatchTableWriteBuffer(
    TTableWriterOptionsPtr& writerOptions,
    ETableSchemaMode schemaMode,
    const TEpochSchema& schema) const
{
    // This is the only reliable case when column count from schema will match column count of data.
    if (writerOptions->OptimizeFor == EOptimizeFor::Scan &&
        !schema->Columns().empty() &&
        schemaMode == NTableClient::ETableSchemaMode::Strong)
    {
        THashSet<std::string> groups;
        int singleColumnGroupCount = 0;

        for (const auto& column : schema->Columns()) {
            if (column.Group()) {
                groups.emplace(*column.Group());
            } else {
                ++singleColumnGroupCount;
            }
        }

        int dataBlockWriterCount = singleColumnGroupCount + groups.size();
        writerOptions->BufferSize = std::min(
            dataBlockWriterCount * Config_->DesiredBlockSize,
            Config_->MaxEstimatedWriteBufferSize);
        writerOptions->BlockSize = Config_->DesiredBlockSize;
    }
}

void TOperationControllerBase::PrepareOutputTables()
{ }

void TOperationControllerBase::LockOutputTablesAndGetAttributes()
{
    YT_TLOG_INFO("Locking output tables");

    {
        auto proxy = CreateObjectServiceWriteProxy(OutputClient_);
        auto batchReq = proxy.ExecuteBatch();
        for (const auto& table : UpdatingTables_) {
            auto req = TTableYPathProxy::Lock(table->GetObjectIdPath());
            SetTransactionId(req, GetTransactionForOutputTable(table)->GetId());
            GenerateMutationId(req);
            req->set_mode(ToProto(table->TableUploadOptions.LockMode));
            req->Tag() = table;
            batchReq->AddRequest(req);
        }
        auto batchRspOrError = WaitFor(batchReq->Invoke());
        THROW_ERROR_EXCEPTION_IF_FAILED(
            GetCumulativeError(batchRspOrError),
            "Error locking output tables");

        const auto& batchRsp = batchRspOrError.Value();
        for (const auto& rspOrError : batchRsp->GetResponses<TCypressYPathProxy::TRspLock>()) {
            const auto& rsp = rspOrError.Value();
            const auto& table = std::any_cast<TOutputTablePtr>(rsp->Tag());

            auto objectId = FromProto<TObjectId>(rsp->node_id());
            table->Revision = FromProto<NHydra::TRevision>(rsp->revision());

            table->ExternalTransactionId = rsp->has_external_transaction_id()
                ? FromProto<TTransactionId>(rsp->external_transaction_id())
                : GetTransactionForOutputTable(table)->GetId();

            YT_TLOG_INFO("Output table locked")
                .With("Path", table->GetPath())
                .With("ObjectId", objectId)
                .With("Schema", *table->TableUploadOptions.TableSchema)
                .With("ExternalTransactionId", table->ExternalTransactionId)
                .WithFormat("Revision", "%x", table->Revision);

            InputManager_->ValidateOutputTableLockedCorrectly(table);
        }
    }

    YT_TLOG_INFO("Getting output tables attributes");

    {
        THashMap<TCellTag, TVector<TOutputTablePtr>> perCellUpdatingTables;
        for (const auto& table : UpdatingTables_) {
            perCellUpdatingTables[table->ExternalCellTag].push_back(table);
        }

        std::vector<TFuture<TObjectServiceProxy::TRspExecuteBatchPtr>> futures;
        for (const auto& [externalCellTag, tables] : perCellUpdatingTables) {
            auto proxy = CreateObjectServiceReadProxy(OutputClient_, EMasterChannelKind::Follower, externalCellTag);
            auto batchReq = proxy.ExecuteBatch();

            YT_TLOG_DEBUG("Fetching attributes of output tables from external cell")
                .With("CellTag", externalCellTag)
                .With("NodeCount", tables.size());

            for (const auto& table : tables) {
                auto req = TTableYPathProxy::Get(table->GetObjectIdPath() + "/@");
                ToProto(req->mutable_attributes()->mutable_keys(), std::vector<std::string>{
                    "schema_id",
                    "account",
                    "chunk_writer",
                    "primary_medium",
                    "replication_factor",
                    "row_count",
                    "vital",
                    "enable_skynet_sharing",
                    "atomicity",
                });
                req->Tag() = table;
                SetTransactionId(req, table->ExternalTransactionId);

                batchReq->AddRequest(req);
            }

            futures.push_back(batchReq->Invoke());
        }

        auto checkErrorExternalCells = [] (const auto& error) {
            THROW_ERROR_EXCEPTION_IF_FAILED(error, "Error getting attributes of output tables from external cells");
        };

        auto responses = WaitFor(AllSucceeded(futures));
        checkErrorExternalCells(responses);

        THashMap<TOutputTablePtr, IAttributeDictionaryPtr> tableAttributes;
        for (const auto& response : responses.Value()) {
            checkErrorExternalCells(GetCumulativeError(response));
            auto rspsOrErrors = response->GetResponses<TTableYPathProxy::TRspGet>();
            for (const auto& rspOrError : rspsOrErrors) {
                const auto& rsp = rspOrError.Value();

                auto table = std::any_cast<TOutputTablePtr>(rsp->Tag());
                auto attributes = ConvertToAttributes(TYsonString(rsp->value()));
                tableAttributes.emplace(std::move(table), std::move(attributes));
            }
        }

        YT_TLOG_DEBUG("Finished fetching output tables schema from external cells");

        for (const auto& [table, attributes] : tableAttributes) {
            if (table->IsFile()) {
                continue;
            }
            auto receivedSchemaId = attributes->GetAndRemove<TGuid>("schema_id");
            if (receivedSchemaId != table->SchemaId) {
                THROW_ERROR_EXCEPTION(
                    NScheduler::EErrorCode::OperationFailedWithInconsistentLocking,
                    "Schema of an output table %v has changed between schema fetch and lock acquisition",
                    table->GetPath())
                    .With("expected_schema_id", table->SchemaId)
                    .With("received_schema_id", receivedSchemaId);
            }
        }

        // Getting attributes from primary cell
        auto proxy = CreateObjectServiceReadProxy(OutputClient_, EMasterChannelKind::Follower);
        auto batchReq = proxy.ExecuteBatch();

        YT_TLOG_DEBUG("Fetching attributes of output tables from native cell");

        for (const auto& table : UpdatingTables_) {
            auto req = TTableYPathProxy::Get(table->GetObjectIdPath() + "/@");
            ToProto(req->mutable_attributes()->mutable_keys(), std::vector<std::string>{
                "effective_acl",
                "tablet_state",
                "backup_state",
                "tablet_statistics",
                "max_overlapping_store_count",
            });
            req->Tag() = table;
            SetTransactionId(req, GetTransactionForOutputTable(table)->GetId());
            batchReq->AddRequest(req);
        }

        auto batchRspOrError = WaitFor(batchReq->Invoke());
        THROW_ERROR_EXCEPTION_IF_FAILED(
            GetCumulativeError(batchRspOrError),
            "Error getting attributes of output tables from native cell");
        const auto& batchRsp = batchRspOrError.Value();

        auto rspsOrError = batchRsp->GetResponses<TTableYPathProxy::TRspGet>();
        for (const auto& rspOrError : rspsOrError) {
            const auto& rsp = rspOrError.Value();

            auto table = std::any_cast<TOutputTablePtr>(rsp->Tag());
            auto attributes = ConvertToAttributes(TYsonString(rsp->value()));

            auto it = tableAttributes.find(table);
            YT_VERIFY(it != tableAttributes.end());
            it->second->MergeFrom(*attributes.Get());
        }

        YT_TLOG_DEBUG("Finished fetching output tables schema from native cell");

        YT_TLOG_DEBUG("Fetching max heavy columns from master");

        TGetNodeOptions options;
        options.ReadFrom = EMasterChannelKind::Cache;

        auto maxHeavyColumnsRspOrError = WaitFor(OutputClient_->GetNode("//sys/@config/chunk_manager/max_heavy_columns", options));
        THROW_ERROR_EXCEPTION_IF_FAILED(maxHeavyColumnsRspOrError, "Failed to get max heavy columns from master");

        auto maxHeavyColumns = ConvertTo<int>(maxHeavyColumnsRspOrError.Value());

        YT_TLOG_DEBUG("Finished fetching max heavy columns")
            .With("MaxHeavyColumns", maxHeavyColumns);

        for (const auto& [table, attributes] : tableAttributes) {
            const auto& path = table->GetPath();

            if (table->Dynamic) {
                auto tabletState = attributes->Get<ETabletState>("tablet_state");
                if (OperationType_ == EOperationType::RemoteCopy) {
                    if (tabletState != ETabletState::Unmounted) {
                        THROW_ERROR_EXCEPTION("Remote copy is only allowed to unmounted table, "
                            "while output table %v has tablet state %Qv",
                            path,
                            tabletState);
                    }
                } else {
                    if (tabletState != ETabletState::Mounted && tabletState != ETabletState::Frozen) {
                        THROW_ERROR_EXCEPTION("Output table %v tablet state %Qv does not allow to write into it",
                            path,
                            tabletState);
                    }
                }

                auto backupState = attributes->Get<ETableBackupState>("backup_state", ETableBackupState::None);
                if (backupState != ETableBackupState::None) {
                    THROW_ERROR_EXCEPTION("Output table %v backup state %Qlv does not allow to write into it",
                        path,
                        backupState);
                }

                if (UserTransactionId_ && !Config_->AllowBulkInsertUnderUserTransaction) {
                    THROW_ERROR_EXCEPTION(
                        "Operations with output to dynamic tables cannot be run under user transaction")
                        .With("user_transaction_id", UserTransactionId_);
                }

                auto atomicity = attributes->Get<EAtomicity>("atomicity");
                if (atomicity != Spec_->Atomicity) {
                    THROW_ERROR_EXCEPTION("Output table %v atomicity %Qv does not match spec atomicity %Qlv",
                        path,
                        atomicity,
                        Spec_->Atomicity);
                }

                if (table->TableUploadOptions.UpdateMode == EUpdateMode::Append) {
                    auto overlappingStoreCount = TryGetInt64(
                        attributes->GetYson("tablet_statistics").ToString(),
                        "/overlapping_store_count");
                    if (!overlappingStoreCount) {
                        THROW_ERROR_EXCEPTION("Output table %v does not have @tablet_statistics/overlapping_store_count attribute",
                            path);
                    }
                    auto maxOverlappingStoreCount = attributes->Get<int>(
                        "max_overlapping_store_count",
                        DefaultMaxOverlappingStoreCount);

                    if (*overlappingStoreCount >= maxOverlappingStoreCount) {
                        THROW_ERROR_EXCEPTION(
                            "Cannot write to output table %v since overlapping store count limit is exceeded",
                            path)
                            .With("overlapping_store_count", *overlappingStoreCount)
                            .With("max_overlapping_store_count", maxOverlappingStoreCount);
                    }
                }
            }

            table->Account = attributes->Get<std::string>("account");

            if (table->TableUploadOptions.TableSchema->IsSorted()) {
                table->TableWriterOptions->ValidateSorted = true;
                table->TableWriterOptions->ValidateUniqueKeys = table->TableUploadOptions.TableSchema->IsUniqueKeys();
            } else {
                table->TableWriterOptions->ValidateSorted = false;
            }

            table->TableWriterOptions->CompressionCodec = table->TableUploadOptions.CompressionCodec;
            table->TableWriterOptions->ErasureCodec = table->TableUploadOptions.ErasureCodec;
            table->TableWriterOptions->EnableStripedErasure = table->TableUploadOptions.EnableStripedErasure;
            table->TableWriterOptions->ReplicationFactor = attributes->Get<int>("replication_factor");
            auto primaryMedium = attributes->Get<std::string>("primary_medium");
            if (Config_->ForbidOperationsOnOffshoreMedia) {
                auto mediumDescriptor = GetMediumDirectory()->FindByName(primaryMedium);
                if (mediumDescriptor && mediumDescriptor->IsOffshore()) {
                    THROW_ERROR_EXCEPTION(
                        "Operations on tables with offshore medium are forbidden by controller agent config")
                        .With("table_path", table->Path)
                        .With("primary_medium", primaryMedium);
                }
            }
            table->TableWriterOptions->MediumName = primaryMedium;
            table->TableWriterOptions->Account = attributes->Get<std::string>("account");
            table->TableWriterOptions->ChunksVital = attributes->Get<bool>("vital");
            table->TableWriterOptions->OptimizeFor = table->TableUploadOptions.OptimizeFor;
            table->TableWriterOptions->ChunkFormat = table->TableUploadOptions.ChunkFormat;
            table->TableWriterOptions->EnableSkynetSharing = attributes->Get<bool>("enable_skynet_sharing", false);
            table->TableWriterOptions->MaxHeavyColumns = maxHeavyColumns;

            // Workaround for YT-5827.
            if (table->TableUploadOptions.TableSchema->IsEmpty() &&
                table->TableUploadOptions.TableSchema->IsStrict())
            {
                table->TableWriterOptions->OptimizeFor = EOptimizeFor::Lookup;
                table->TableWriterOptions->ChunkFormat = {};
            }

            if (Spec_->EnableWriteBufferSizeEstimation) {
                PatchTableWriteBuffer(
                    table->TableWriterOptions,
                    table->TableUploadOptions.SchemaMode,
                    table->TableUploadOptions.TableSchema);
            }

            table->EffectiveAcl = attributes->GetYson("effective_acl");
            table->WriterConfig = attributes->FindYson("chunk_writer");

            YT_TLOG_INFO("Output table attributes fetched")
                .With("Path", path)
                .With("Options", ConvertToYsonString(table->TableWriterOptions, EYsonFormat::Text).ToString())
                .With("UploadTransactionId", table->UploadTransactionId);
        }
    }
}

void TOperationControllerBase::BeginUploadOutputTables(const std::vector<TOutputTablePtr>& tables)
{
    THashMap<TCellTag, std::vector<TOutputTablePtr>> nativeCellTagToTables;
    for (const auto& table : tables) {
        nativeCellTagToTables[CellTagFromId(table->ObjectId)].push_back(table);
    }

    THashMap<TCellTag, std::vector<TOutputTablePtr>> externalCellTagToTables;
    for (const auto& table : tables) {
        externalCellTagToTables[table->ExternalCellTag].push_back(table);
    }

    {
        YT_TLOG_INFO("Starting upload for output tables");

        std::vector<TFuture<TObjectServiceProxy::TRspExecuteBatchPtr>> asyncResults;
        for (const auto& [nativeCellTag, tables] : nativeCellTagToTables) {
            auto proxy = CreateObjectServiceWriteProxy(OutputClient_, nativeCellTag);
            auto batchReq = proxy.ExecuteBatch();
            for (const auto& table : tables) {
                auto req = TTableYPathProxy::BeginUpload(table->GetObjectIdPath());
                SetTransactionId(req, GetTransactionForOutputTable(table)->GetId());
                GenerateMutationId(req);
                req->Tag() = table;

                if (!table->IsFile()) {
                    req->set_optimize_for(ToProto(table->TableUploadOptions.OptimizeFor));

                    // Schema revision should be equal to 1 iff schema does not change
                    // between being fetched from master while preparing output tables
                    // and sent to master during begin upload.
                    if (table->TableUploadOptions.TableSchema.GetRevision() == 1) {
                        YT_TLOG_INFO("Sending schema id")
                            .With("SchemaId", table->TableUploadOptions.SchemaId);
                        YT_VERIFY(table->TableUploadOptions.SchemaId);
                        ToProto(req->mutable_table_schema_id(), table->TableUploadOptions.SchemaId);
                    } else {
                        // Sending schema, since in this case it might be not registered on master yet.
                        YT_TLOG_DEBUG("Sending full table schema to master during begin upload")
                            .With("TableSchemaRevision", table->TableUploadOptions.TableSchema.GetRevision());
                        ToProto(req->mutable_table_schema(), table->TableUploadOptions.TableSchema.Get());
                    }

                    req->set_schema_mode(ToProto(table->TableUploadOptions.SchemaMode));
                }
                req->set_update_mode(ToProto(table->TableUploadOptions.UpdateMode));
                req->set_lock_mode(ToProto(table->TableUploadOptions.LockMode));
                req->set_upload_transaction_title(Format("Upload to %v from operation %v",
                    table->GetPath(),
                    OperationId_));
                batchReq->AddRequest(req);
            }

            asyncResults.push_back(batchReq->Invoke());
        }

        auto checkError = [] (const auto& error) {
            THROW_ERROR_EXCEPTION_IF_FAILED(error, "Error starting upload for output tables");
        };

        auto result = WaitFor(AllSucceeded(asyncResults));
        checkError(result);

        for (const auto& batchRsp : result.Value()) {
            checkError(GetCumulativeError(batchRsp));
            for (const auto& rspOrError : batchRsp->GetResponses<TTableYPathProxy::TRspBeginUpload>()) {
                const auto& rsp = rspOrError.Value();

                auto table = std::any_cast<TOutputTablePtr>(rsp->Tag());
                table->UploadTransactionId = FromProto<TTransactionId>(rsp->upload_transaction_id());
                table->SchemaId = FromProto<TMasterTableSchemaId>(rsp->upload_chunk_schema_id());
            }
        }
    }

    {
        YT_TLOG_INFO("Getting output tables upload parameters");

        std::vector<TFuture<TObjectServiceProxy::TRspExecuteBatchPtr>> asyncResults;
        for (const auto& [externalCellTag, tables] : externalCellTagToTables) {
            auto proxy = CreateObjectServiceReadProxy(OutputClient_, EMasterChannelKind::Follower, externalCellTag);
            auto batchReq = proxy.ExecuteBatch();
            for (const auto& table : tables) {
                auto req = TTableYPathProxy::GetUploadParams(table->GetObjectIdPath());
                SetTransactionId(req, table->UploadTransactionId);
                req->Tag() = table;
                if (table->TableUploadOptions.TableSchema->IsSorted() &&
                    !table->Dynamic &&
                    table->TableUploadOptions.UpdateMode == EUpdateMode::Append)
                {
                    req->set_fetch_last_key(true);
                }
                if (table->Dynamic &&
                    OperationType_ == EOperationType::RemoteCopy &&
                    table->TableUploadOptions.TableSchema->HasHunkColumns())
                {
                    req->set_fetch_tablet_hunk_chunk_list_ids(true);
                }
                batchReq->AddRequest(req);
            }

            asyncResults.push_back(batchReq->Invoke());
        }

        auto checkError = [] (const auto& error) {
            THROW_ERROR_EXCEPTION_IF_FAILED(error, "Error getting upload parameters of output tables");
        };

        auto result = WaitFor(AllSucceeded(asyncResults));
        checkError(result);

        for (const auto& batchRsp : result.Value()) {
            checkError(GetCumulativeError(batchRsp));
            for (const auto& rspOrError : batchRsp->GetResponses<TTableYPathProxy::TRspGetUploadParams>()) {
                const auto& rsp = rspOrError.Value();
                auto table = std::any_cast<TOutputTablePtr>(rsp->Tag());

                if (table->Dynamic) {
                    table->PivotKeys = FromProto<std::vector<TLegacyOwningKey>>(rsp->pivot_keys());
                    table->TabletChunkListIds = FromProto<std::vector<TChunkListId>>(rsp->tablet_chunk_list_ids());
                    table->TabletHunkChunkListIds = FromProto<std::vector<TChunkListId>>(rsp->tablet_hunk_chunk_list_ids());
                } else {
                    const auto& schema = table->TableUploadOptions.TableSchema;
                    table->OutputChunkListId = FromProto<TChunkListId>(rsp->chunk_list_id());
                    if (schema->IsSorted() && table->TableUploadOptions.UpdateMode == EUpdateMode::Append) {
                        TUnversionedOwningRow row;
                        FromProto(&row, rsp->last_key());
                        auto fixedRow = LegacyKeyToKeyFriendlyOwningRow(row, schema->GetKeyColumnCount());
                        if (row != fixedRow) {
                            YT_TLOG_DEBUG("Table last key fixed")
                                .With("Path", table->GetPath())
                                .WithFormat("LastKey", "%v -> %v", row, fixedRow);
                            row = fixedRow;
                        }
                        auto capturedRow = RowBuffer_->CaptureRow(row);
                        table->LastKey = TKey::FromRowUnchecked(capturedRow, schema->GetKeyColumnCount());
                        YT_TLOG_DEBUG("Writing to table in sorted append mode")
                            .With("Path", table->GetPath())
                            .With("LastKey", table->LastKey);
                    }
                }

                YT_TLOG_INFO("Upload parameters of output table received")
                    .With("Path", table->GetPath())
                    .With("ChunkListId", table->OutputChunkListId);
            }
        }
    }
}

void TOperationControllerBase::FetchUserFiles()
{
    std::vector<TUserFile*> userFiles;

    TMasterChunkSpecFetcherPtr chunkSpecFetcher;

    auto initializeFetcher = [&] {
        if (chunkSpecFetcher) {
            return;
        }
        chunkSpecFetcher = New<TMasterChunkSpecFetcher>(
            InputManager_->GetClient(LocalClusterName),
            InputManager_->GetNodeDirectory(LocalClusterName),
            GetCancelableInvoker(),
            TMasterChunkSpecFetcherOptions{
                .MaxChunksPerFetch = Config_->MaxChunksPerFetch,
                .MaxChunksPerLocateRequest = Config_->MaxChunksPerLocateRequest,
                .FetchRequestInitializer = [&] (const TChunkOwnerYPathProxy::TReqFetchPtr& req, int fileIndex) {
                    const auto& file = *userFiles[fileIndex];
                    req->set_fetch_all_meta_extensions(false);
                    req->add_extension_tags(TProtoExtensionTag<NChunkClient::NProto::TMiscExt>::Value);
                    if (file.Type == EObjectType::File && file.Path.GetColumns() && Spec_->UserFileColumnarStatistics->Enabled) {
                        req->add_extension_tags(TProtoExtensionTag<THeavyColumnStatisticsExt>::Value);
                    }
                    if (file.Dynamic || IsBoundaryKeysFetchEnabled()) {
                        req->add_extension_tags(TProtoExtensionTag<TBoundaryKeysExt>::Value);
                    }
                    if (file.Dynamic) {
                        if (!Spec_->EnableDynamicStoreRead.value_or(true)) {
                            req->set_omit_dynamic_stores(true);
                        }
                        if (OperationType_ == EOperationType::RemoteCopy) {
                            req->set_throw_on_chunk_views(true);
                        }
                    }
                    // NB: We always fetch parity replicas since
                    // erasure reader can repair data on flight.
                    req->set_fetch_parity_replicas(true);
                    AddCellTagToSyncWith(req, file.ObjectId);
                    SetTransactionId(req, file.ExternalTransactionId);
                },
            },
            Logger);
    };

    auto addFileForFetching = [&userFiles, &chunkSpecFetcher, &initializeFetcher] (TUserFile& file) {
        initializeFetcher();
        int fileIndex = userFiles.size();
        userFiles.push_back(&file);

        auto readRanges = [&] () -> std::vector<TReadRange> {
            switch (file.Type) {
                case EObjectType::Table:
                    return file.Path.GetNewRanges(file.Schema->ToComparator(), file.Schema->GetKeyColumnTypes());
                case EObjectType::File:
                    return {TReadRange()};
                default:
                    YT_ABORT();
            }
        }();

        chunkSpecFetcher->Add(
            file.ObjectId,
            file.ExternalCellTag,
            file.ChunkCount,
            fileIndex,
            readRanges);
    };

    for (auto& [userJobSpec, files] : UserJobFiles_) {
        for (auto& file : files) {
            YT_TLOG_INFO("Adding user file for fetch")
                .With("Path", file.Path)
                .With("TaskTitle", userJobSpec->TaskTitle);

            addFileForFetching(file);
        }
    }

    if (BaseLayer_) {
        YT_TLOG_INFO("Adding base layer for fetch")
            .With("Path", BaseLayer_->Path);

        addFileForFetching(*BaseLayer_);
    }

    if (!chunkSpecFetcher) {
        YT_TLOG_INFO("No user files to fetch");
        return;
    }

    YT_TLOG_INFO("Fetching user files");

    WaitFor(chunkSpecFetcher->Fetch())
        .ThrowOnError();

    YT_TLOG_INFO("User files fetched")
        .With("ChunkCount", chunkSpecFetcher->ChunkSpecs().size());

    for (auto& chunkSpec : chunkSpecFetcher->ChunkSpecs()) {
        auto chunkId = FromProto<TChunkId>(chunkSpec.chunk_id());
        if (IsDynamicTabletStoreType(TypeFromId(chunkId))) {
            const auto& fileName = userFiles[chunkSpec.table_index()]->Path;
            THROW_ERROR_EXCEPTION(
                "Dynamic store read is not supported for user files but it is "
                "enabled for user file %Qv; consider disabling dynamic store read "
                "in operation spec by setting \"enable_dynamic_store_read\" option "
                "to false or disable dynamic store read for table by setting attribute "
                "\"enable_dynamic_store_read\" to false and remounting table.",
                fileName);
        }

        // NB(gritukan): all user files chunks should have table_index = 0.
        int tableIndex = chunkSpec.table_index();
        chunkSpec.set_table_index(0);

        userFiles[tableIndex]->ChunkSpecs.push_back(chunkSpec);
    }
}

void TOperationControllerBase::ValidateUserFileSizes()
{
    YT_TLOG_INFO("Validating user file sizes");
    bool hasFiles = false;
    for (const auto& [_, files] : UserJobFiles_) {
        for (const auto& file : files) {
            YT_VERIFY(!file.Path.GetCluster().has_value());
            hasFiles = true;
        }
    }

    if (!hasFiles) {
        YT_TLOG_INFO("No user files");
        return;
    }

    auto columnarStatisticsFetcher = New<TColumnarStatisticsFetcher>(
        GetCancelableInvoker(),
        InputManager_->GetClient(LocalClusterName),
        TColumnarStatisticsFetcher::TOptions{
            .Config = Config_->Fetcher,
            .NodeDirectory = InputManager_->GetNodeDirectory(LocalClusterName),
            .ChunkScraper = InputManager_->CreateFetcherChunkScraper(LocalClusterName),
            .Mode = Spec_->UserFileColumnarStatistics->Mode,
            .EnableEarlyFinish = Config_->EnableColumnarStatisticsEarlyFinish,
            .Logger = Logger,
        });

    // Collect columnar statistics for table files with column selectors.
    for (auto& [_, files] : UserJobFiles_) {
        for (auto& file : files) {
            if (file.Type == EObjectType::Table) {
                for (const auto& chunkSpec : file.ChunkSpecs) {
                    auto chunk = New<TInputChunk>(chunkSpec, file.Schema->GetKeyColumnCount());
                    file.Chunks.emplace_back(chunk);
                    if (file.Path.GetColumns() && Spec_->UserFileColumnarStatistics->Enabled) {
                        auto stableColumnNames = MapNamesToStableNames(
                            *file.Schema,
                            *file.Path.GetColumns(),
                            NonexistentColumnName);
                        columnarStatisticsFetcher->AddChunk(chunk, stableColumnNames);
                    }
                }
            }
        }
    }

    if (columnarStatisticsFetcher->GetChunkCount() > 0) {
        YT_TLOG_INFO("Fetching columnar statistics for table files with column selectors")
            .With("ChunkCount", columnarStatisticsFetcher->GetChunkCount());
        WaitFor(columnarStatisticsFetcher->Fetch())
            .ThrowOnError();
        columnarStatisticsFetcher->ApplyColumnSelectivityFactors();
    }

    VerifyEventualExpiration(std::move(columnarStatisticsFetcher), Logger);

    auto updateOptional = [] (auto& updated, auto patch, auto defaultValue)
    {
        if (!updated.has_value()) {
            updated = patch.value_or(defaultValue);
        } else if (patch.has_value()) {
            updated = std::min(updated.value(), patch.value());
        }
    };

    auto userFileLimitsPatch = New<TUserFileLimitsPatchConfig>();
    for (const auto& [treeName, _] : PoolTreeControllerSettingsMap_) {
        auto it = Config_->UserFileLimitsPerTree.find(treeName);
        bool found = it != Config_->UserFileLimitsPerTree.end();
        updateOptional(
            userFileLimitsPatch->MaxSize,
            found ? it->second->MaxSize : std::optional<i64>(),
            Config_->UserFileLimits->MaxSize);
        updateOptional(
            userFileLimitsPatch->MaxTableDataWeight,
            found ? it->second->MaxTableDataWeight : std::optional<i64>(),
            Config_->UserFileLimits->MaxTableDataWeight);
        updateOptional(
            userFileLimitsPatch->MaxChunkCount,
            found ? it->second->MaxChunkCount : std::optional<i64>(),
            Config_->UserFileLimits->MaxChunkCount);
    }

    auto userFileLimits = New<TUserFileLimitsConfig>();
    userFileLimits->MaxSize = userFileLimitsPatch->MaxSize.value();
    userFileLimits->MaxTableDataWeight = userFileLimitsPatch->MaxTableDataWeight.value();
    userFileLimits->MaxChunkCount = userFileLimitsPatch->MaxChunkCount.value();

    auto validateFile = [&userFileLimits, this] (const TUserFile& file) {
        YT_TLOG_DEBUG("Validating user file")
            .With("FileName", file.FileName)
            .With("Path", file.Path)
            .With("Type", file.Type)
            .With("HasColumns", file.Path.GetColumns().has_value());
        i64 chunkCount = file.Type == NObjectClient::EObjectType::File ? file.ChunkCount : std::ssize(file.Chunks);
        if (chunkCount > userFileLimits->MaxChunkCount) {
            THROW_ERROR_EXCEPTION(
                "User file %v exceeds chunk count limit: %v > %v",
                file.Path.GetPath(),
                chunkCount,
                userFileLimits->MaxChunkCount)
                .With("full_path", file.Path);
        }
        if (file.Type == NObjectClient::EObjectType::Table) {
            i64 dataWeight = 0;
            for (const auto& chunk : file.Chunks) {
                dataWeight += chunk->GetDataWeight();
            }
            if (dataWeight > userFileLimits->MaxTableDataWeight) {
                THROW_ERROR_EXCEPTION(
                    "User file table %v exceeds data weight limit: %v > %v",
                    file.Path.GetPath(),
                    dataWeight,
                    userFileLimits->MaxTableDataWeight)
                    .With("full_path", file.Path);
            }
        } else {
            i64 uncompressedSize = 0;
            for (const auto& chunkSpec : file.ChunkSpecs) {
                uncompressedSize += GetChunkUncompressedDataSize(chunkSpec);
            }
            if (uncompressedSize > userFileLimits->MaxSize) {
                THROW_ERROR_EXCEPTION(
                    "User file %v exceeds size limit: %v > %v",
                    file.Path,
                    uncompressedSize,
                    userFileLimits->MaxSize);
            }
        }
    };

    for (auto& [_, files] : UserJobFiles_) {
        for (const auto& file : files) {
            validateFile(file);
        }
    }

    if (BaseLayer_) {
        validateFile(*BaseLayer_);
    }
}

void TOperationControllerBase::LockUserFiles()
{
    YT_TLOG_INFO("Locking user files");

    auto proxy = CreateObjectServiceWriteProxy(OutputClient_);
    auto batchReq = proxy.ExecuteBatch();

    THashMap<std::pair<TYPath, TTransactionId>, std::vector<TUserFile*>> pathToUserFiles;
    auto registerFile = [&] (TUserFile* file) {
        pathToUserFiles[std::pair{file->Path.GetPath(), *file->TransactionId}].push_back(file);
    };

    for (auto& [userJobSpec, files] : UserJobFiles_) {
        for (auto& file : files) {
            registerFile(&file);
        }
    }

    if (BaseLayer_) {
        registerFile(&*BaseLayer_);
    }

    for (const auto& [pathTransactionIdPair, files] : pathToUserFiles) {
        auto req = TFileYPathProxy::Lock(pathTransactionIdPair.first);
        req->set_mode(ToProto(ELockMode::Snapshot));
        GenerateMutationId(req);
        SetTransactionId(req, pathTransactionIdPair.second);
        req->Tag() = &files;
        batchReq->AddRequest(req);
    }

    auto batchRspOrError = WaitFor(batchReq->Invoke());
    THROW_ERROR_EXCEPTION_IF_FAILED(
        GetCumulativeError(batchRspOrError),
        "Error locking user files");

    const auto& batchRsp = batchRspOrError.Value();
    for (const auto& rspOrError : batchRsp->GetResponses<TCypressYPathProxy::TRspLock>()) {
        const auto& rsp = rspOrError.Value();
        const auto& files = *std::any_cast<const std::vector<TUserFile*>*>(rsp->Tag());
        for (auto* file : files) {
            file->ObjectId = FromProto<TObjectId>(rsp->node_id());
            file->ExternalTransactionId = rsp->has_external_transaction_id()
                ? FromProto<TTransactionId>(rsp->external_transaction_id())
                : *file->TransactionId;
        }
    }
}

void TOperationControllerBase::GetUserFilesAttributes()
{
    // XXX(babenko): refactor; in particular, request attributes from external cells
    YT_TLOG_INFO("Getting user files attributes");

    // Dynamic config can change while the batch is in flight.
    auto layerMediaRestrictions = Config_->LayerMediaRestrictions;

    for (const auto& [_, files] : UserJobFiles_) {
        for (const auto& file : files) {
            if (file.Path.GetCluster().has_value()) {
                THROW_ERROR_EXCEPTION("User file must not have \"cluster\" attribute")
                    .With("file_path", file.Path);
            }
        }
    }

    for (auto& [userJobSpec, files] : UserJobFiles_) {
        GetUserObjectBasicAttributes(
            InputManager_->GetClient(LocalClusterName),
            MakeUserObjectList(files),
            InputTransactions_->GetLocalInputTransactionId(),
            Logger().WithTag("TaskTitle", userJobSpec->TaskTitle),
            EPermission::Read,
            TGetUserObjectBasicAttributesOptions{
                .OmitInaccessibleRows = Spec_->OmitInaccessibleRows,
                .PopulateSecurityTags = true,
                .RenameColumns = true,
            });
    }

    if (BaseLayer_) {
        std::vector<TUserObject*> layers(1, &*BaseLayer_);

        GetUserObjectBasicAttributes(
            InputManager_->GetClient(LocalClusterName),
            layers,
            InputTransactions_->GetLocalInputTransactionId(),
            Logger,
            EPermission::Read,
            TGetUserObjectBasicAttributesOptions{
                .PopulateSecurityTags = true,
            });
    }

    for (const auto& files : GetValues(UserJobFiles_)) {
        for (const auto& file : files) {
            const auto& path = file.Path.GetPath();
            if (!file.Layer && file.Type != EObjectType::Table && file.Type != EObjectType::File) {
                THROW_ERROR_EXCEPTION("User file %v has invalid type: expected %Qlv or %Qlv, actual %Qlv",
                    path,
                    EObjectType::Table,
                    EObjectType::File,
                    file.Type);
            }
            if (file.Layer && file.Type != EObjectType::File) {
                THROW_ERROR_EXCEPTION("User layer %v has invalid type: expected %Qlv, actual %Qlv",
                    path,
                    EObjectType::File,
                    file.Type);
            }
        }
    }

    if (BaseLayer_ && BaseLayer_->Type != EObjectType::File) {
        THROW_ERROR_EXCEPTION("User layer %v has invalid type: expected %Qlv, actual %Qlv",
            BaseLayer_->Path,
            EObjectType::File,
            BaseLayer_->Type);
    }


    auto proxy = CreateObjectServiceReadProxy(InputManager_->GetClient(LocalClusterName), EMasterChannelKind::Follower);
    auto batchReq = proxy.ExecuteBatch();

    for (const auto& files : GetValues(UserJobFiles_)) {
        for (const auto& file : files) {
            {
                auto req = TYPathProxy::Get(file.GetObjectIdPath() + "/@");
                SetTransactionId(req, *file.TransactionId);
                std::vector<std::string> attributeKeys;
                attributeKeys.emplace_back("file_name");
                attributeKeys.emplace_back("account");
                switch (file.Type) {
                    case EObjectType::File:
                        attributeKeys.emplace_back("executable");
                        attributeKeys.emplace_back("filesystem");
                        attributeKeys.emplace_back("access_method");
                        attributeKeys.emplace_back("primary_medium");
                        break;

                    case EObjectType::Table:
                        attributeKeys.emplace_back("format");
                        attributeKeys.emplace_back("dynamic");
                        attributeKeys.emplace_back("schema");
                        attributeKeys.emplace_back("retained_timestamp");
                        attributeKeys.emplace_back("unflushed_timestamp");
                        attributeKeys.emplace_back("enable_dynamic_store_read");
                        break;

                    default:
                        YT_ABORT();
                }
                attributeKeys.emplace_back("key");
                attributeKeys.emplace_back("chunk_count");
                attributeKeys.emplace_back("content_revision");
                ToProto(req->mutable_attributes()->mutable_keys(), attributeKeys);
                batchReq->AddRequest(req, "get_attributes");
            }

            {
                auto req = TYPathProxy::Get(file.Path.GetPath() + "&/@");
                SetTransactionId(req, *file.TransactionId);
                ToProto(req->mutable_attributes()->mutable_keys(), std::vector<std::string>{
                    "key",
                    "file_name"
                });
                batchReq->AddRequest(req, "get_link_attributes");
            }
        }
    }

    bool validateBaseLayerMedium = BaseLayer_ && !layerMediaRestrictions.empty();
    if (validateBaseLayerMedium) {
        auto req = TYPathProxy::Get(BaseLayer_->GetObjectIdPath() + "/@");
        SetTransactionId(req, *BaseLayer_->TransactionId);
        ToProto(req->mutable_attributes()->mutable_keys(), std::vector<std::string>{
            "primary_medium",
        });
        batchReq->AddRequest(req, "get_base_layer_attributes");
    }

    auto batchRspOrError = WaitFor(batchReq->Invoke());
    THROW_ERROR_EXCEPTION_IF_FAILED(batchRspOrError, "Error getting attributes of user files");
    const auto& batchRsp = batchRspOrError.Value();

    auto getAttributesRspsOrError = batchRsp->GetResponses<TYPathProxy::TRspGetKey>("get_attributes");
    auto getLinkAttributesRspsOrError = batchRsp->GetResponses<TYPathProxy::TRspGetKey>("get_link_attributes");

    int index = 0;
    for (auto& [userJobSpec, files] : UserJobFiles_) {
        THashSet<std::string> userFileNames;
        try {
            for (auto& file : files) {
                const auto& path = file.Path.GetPath();

                {
                    const auto& rspOrError = getAttributesRspsOrError[index];
                    THROW_ERROR_EXCEPTION_IF_FAILED(rspOrError, "Error getting attributes of user file %v", path);
                    const auto& rsp = rspOrError.Value();
                    const auto& linkRsp = getLinkAttributesRspsOrError[index];
                    index++;

                    file.Attributes = ConvertToAttributes(TYsonString(rsp->value()));
                    const auto& attributes = *file.Attributes;

                    try {
                        if (const auto& fileNameFromPath = file.Path.GetFileName()) {
                            file.FileName = *fileNameFromPath;
                        } else {
                            const auto* actualAttributes = &attributes;
                            IAttributeDictionaryPtr linkAttributes;
                            if (linkRsp.IsOK()) {
                                linkAttributes = ConvertToAttributes(TYsonString(linkRsp.Value()->value()));
                                actualAttributes = linkAttributes.Get();
                            }
                            if (const auto& fileNameAttribute = actualAttributes->Find<std::string>("file_name")) {
                                file.FileName = *fileNameAttribute;
                            } else if (const auto& keyAttribute = actualAttributes->Find<std::string>("key")) {
                                file.FileName = *keyAttribute;
                            } else {
                                THROW_ERROR_EXCEPTION("Couldn't infer file name for user file");
                            }
                        }
                    } catch (const std::exception& ex) {
                        // NB: Some of the above Gets and Finds may throw due to, e.g., type mismatch.
                        THROW_ERROR_EXCEPTION("Error parsing attributes of user file %v",
                            path).With(ex);
                    }

                    switch (file.Type) {
                        case EObjectType::File:
                            file.Executable = attributes.Get<bool>("executable", false);
                            file.Executable = file.Path.GetExecutable().value_or(file.Executable);

                            if (file.Layer) {
                                if (attributes.Get<i64>("chunk_count") == 0) {
                                    THROW_ERROR_EXCEPTION("File %v is empty", file.Path);
                                }

                                if (!layerMediaRestrictions.empty()) {
                                    auto primaryMedium = attributes.Get<std::string>("primary_medium");
                                    ValidateLayerMedium(layerMediaRestrictions, file.Path, primaryMedium);
                                }

                                auto accessMethod = file.Path.GetAccessMethod();
                                if (!accessMethod) {
                                    accessMethod = attributes.Find<ELayerAccessMethod>("access_method");
                                }

                                // We deliberately do not support filesystem in file.Path
                                // since filesystem is the property of the actual file not its path.
                                auto filesystem = attributes.Find<ELayerFilesystem>("filesystem").value_or(ELayerFilesystem::Archive);

                                file.AccessMethod = accessMethod.value_or(ELayerAccessMethod::Local);
                                file.Filesystem = filesystem;
                                ValidateCompatibility(*file.AccessMethod, *file.Filesystem);
                            }
                            break;

                        case EObjectType::Table:
                            file.Dynamic = attributes.Get<bool>("dynamic");
                            file.Schema = attributes.Get<TTableSchemaPtr>("schema");
                            file.RlsReadSpec = TRlsReadSpec::BuildFromRowLevelAclAndTableSchema(
                                file.Schema,
                                file.RowLevelAcl,
                                AuthenticatedUser_,
                                Logger().WithTag("Path", file.GetPath()));

                            YT_TLOG_INFO_IF(file.RlsReadSpec, "User file has non-trivial RLS read spec")
                                .With("Path", file.GetPath())
                                .With("RlsReadSpec", file.RlsReadSpec);

                            if (auto renameDescriptors = file.Path.GetColumnRenameDescriptors()) {
                                YT_TLOG_DEBUG("Start renaming columns of user file");
                                auto description = Format("user file %v", file.GetPath());
                                file.Schema = RenameColumnsInSchema(
                                    description,
                                    file.Schema,
                                    file.Dynamic,
                                    *renameDescriptors,
                                    /*changeStableName*/ !Config_->EnableTableColumnRenaming);
                                YT_TLOG_DEBUG("Columns of user file are renamed")
                                    .With("Path", file.GetPath())
                                    .With("NewSchema", *file.Schema)
                                    .With("RenamedOmmittedInaccessibleColumns", file.OmittedInaccessibleColumns);
                            }
                            file.Format = attributes.FindYson("format");
                            if (!file.Format) {
                                file.Format = file.Path.GetFormat();
                            }
                            // Validate that format is correct.
                            try {
                                if (!file.Format) {
                                    THROW_ERROR_EXCEPTION("Format is not specified");
                                }
                                ConvertTo<TFormat>(file.Format);
                            } catch (const std::exception& ex) {
                                THROW_ERROR_EXCEPTION("Failed to parse format of table file %v",
                                    file.Path).With(ex);
                            }
                            // Validate that timestamp is correct.
                            ValidateDynamicTableTimestamp(file.Path, file.Dynamic, *file.Schema, attributes);
                            break;

                        default:
                            YT_ABORT();
                    }

                    file.Account = attributes.Get<std::string>("account");
                    file.ChunkCount = attributes.Get<i64>("chunk_count");
                    file.ContentRevision = attributes.Get<NHydra::TRevision>("content_revision");

                    YT_TLOG_INFO("User file locked")
                        .With("Path", path)
                        .With("TaskTitle", userJobSpec->TaskTitle)
                        .With("FileName", file.FileName)
                        .With("SecurityTags", file.SecurityTags)
                        .WithFormat("ContentRevision", "%x", file.ContentRevision);
                }

                if (!file.Layer) {
                    const auto& path = file.Path.GetPath();
                    const auto& fileName = file.FileName;

                    if (fileName.empty()) {
                        THROW_ERROR_EXCEPTION("Empty user file name for %v",
                            path);
                    }

                    if (!NFS::IsPathRelativeAndInvolvesNoTraversal(fileName)) {
                        THROW_ERROR_EXCEPTION("User file name %Qv for %v does not point inside the sandbox directory",
                            fileName,
                            path);
                    }

                    if (!userFileNames.insert(fileName).second) {
                        THROW_ERROR_EXCEPTION("Duplicate user file name %Qv for %v",
                            fileName,
                            path);
                    }
                }
            }
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION("Error getting user file attributes")
                .With("task_title", userJobSpec->TaskTitle)
                .With(ex);
        }
    }

    if (validateBaseLayerMedium) {
        auto rspOrError = batchRsp->GetResponse<TYPathProxy::TRspGet>("get_base_layer_attributes");
        THROW_ERROR_EXCEPTION_IF_FAILED(rspOrError, "Error getting attributes of base layer %v", BaseLayer_->Path);

        auto attributes = ConvertToAttributes(TYsonString(rspOrError.Value()->value()));
        auto primaryMedium = attributes->Get<std::string>("primary_medium");
        ValidateLayerMedium(layerMediaRestrictions, BaseLayer_->Path, primaryMedium);
    }
}

void TOperationControllerBase::PrepareInputQuery()
{ }

bool TOperationControllerBase::HasInputQuery(const NScheduler::TInputlyQueryableSpec& spec) const
{
    if (spec.InputQuery) {
        return true;
    }
    for (const auto& table : InputManager_->GetInputTables()) {
        if (table->Path.GetInputQuery()) {
            return true;
        }
    }
    return false;
}

void TOperationControllerBase::ParseInputQuery(const NScheduler::TInputlyQueryableSpec& spec)
{
    bool hasColumnSelector = false;
    bool hasPerTableInputQuery = false;
    for (const auto& table : InputManager_->GetInputTables()) {
        if (table->Path.GetColumns()) {
            hasColumnSelector = true;
        }
        if (table->Path.GetInputQuery()) {
            hasPerTableInputQuery = true;
        }
    }

    if (spec.InputQuery && hasColumnSelector) {
        THROW_ERROR_EXCEPTION("Column filter and QL filter cannot appear in the same operation");
    }
    if (spec.InputQuery && hasPerTableInputQuery) {
        THROW_ERROR_EXCEPTION("Cannot use per-table \"input_query\" with operation \"input_query\" at the same time");
    }
    if (hasPerTableInputQuery && !spec.InputQueryFilterOptions->EnableChunkFilter) {
        THROW_ERROR_EXCEPTION("Cannot use per-table \"input_query\" without \"enable_chunk_filter\" mode");
    }
    if (hasPerTableInputQuery && spec.InputQueryFilterOptions->EnableRowFilter) {
        // TODO: Implement EnableRowFilter. Should work only without table->Path.GetColumns().
        THROW_ERROR_EXCEPTION("Cannot use per-table \"input_query\" with \"enable_row_filter\" mode");
    }
    // We allow hasPerTableInputQuery && hasColumnSelector because per-table input_query cannot contain ProjectClause.

    auto externalCGInfo = New<TExternalCGInfo>();
    auto fetchFunctions = [&] (TRange<std::string> names, const TTypeInferrerMapPtr& typeInferrers, EExecutionBackend /*executionBackend*/) {
        MergeFrom(typeInferrers.Get(), *GetBuiltinTypeInferrers());

        std::vector<std::string> externalNames;
        std::ranges::copy_if(
            names,
            std::back_inserter(externalNames),
            [&] (const auto& name) { return !typeInferrers->contains(name); });

        if (externalNames.empty()) {
            return;
        }

        if (!Config_->UdfRegistryPath) {
            THROW_ERROR_EXCEPTION("External UDF registry is not configured")
                .With("external_names", externalNames);
        }

        auto keys = std::vector<TExternalFunction>();
        keys.reserve(externalNames.size());
        for (const auto& name : externalNames) {
            keys.emplace_back(EExecutionBackend::Native, *Config_->UdfRegistryPath, /*IsSdk*/ false, name);
        }

        auto descriptors = LookupAllUdfDescriptors(keys, Host_->GetClient());

        AppendUdfDescriptors(typeInferrers, externalCGInfo, externalNames, descriptors, EExecutionBackend::Native);
    };

    auto failOnExternalFunctions = [] (TRange<std::string> names, const TTypeInferrerMapPtr& typeInferrers, EExecutionBackend /*executionBackend*/) {
        MergeFrom(typeInferrers.Get(), *GetBuiltinTypeInferrers());
        for (const auto& name : names) {
            if (!typeInferrers->contains(name)) {
                THROW_ERROR_EXCEPTION("Cannot use per-table \"input_query\" with UDFs");
            }
        }
    };

    auto inferSchema = [&] {
        std::vector<TTableSchemaPtr> schemas;
        for (const auto& table : InputManager_->GetInputTables()) {
            schemas.push_back(table->Schema);
        }
        return InferInputSchema(schemas, false);
    };

    auto getColumns = [] (const TTableSchema& desiredSchema, const TTableSchema& tableSchema) {
        std::vector<std::string> columns;
        for (const auto& column : desiredSchema.Columns()) {
            auto columnName = column.Name();
            if (tableSchema.FindColumn(columnName)) {
                columns.push_back(columnName);
            }
        }

        return std::ssize(columns) == tableSchema.GetColumnCount()
            ? std::optional<std::vector<std::string>>()
            : std::make_optional(std::move(columns));
    };

    auto validateQuery = [] (const NQueryClient::TConstQueryPtr& query, bool allowTimestampColumns) {
        try {
            ValidateTableSchema(
                *query->GetTableSchema(),
                /*isTableDynamic*/ false,
                /*options*/ {
                    .AllowUnversionedUpdateColumns = true,
                    .AllowTimestampColumns = allowTimestampColumns,
                    .AllowOperationColumns = true,
                });
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION("Error validating output schema of input query")
                .With(ex);
        }
    };

    if (spec.InputQuery) {
        auto query = PrepareJobQuery(
            *spec.InputQuery,
            spec.InputSchema ? New<TTableSchema>(*spec.InputSchema) : inferSchema(),
            fetchFunctions);
        InputQuerySpec_.emplace(std::move(query), externalCGInfo, spec.InputQueryFilterOptions);
        bool allowTimestampColumns = AnyOf(InputManager_->GetInputTables(), [] (const auto& table) { return table->Path.GetVersionedReadOptions().ReadMode == EVersionedIOMode::LatestTimestamp; });
        validateQuery(InputQuerySpec_->Query, allowTimestampColumns);

        // Use query column filter for input tables.
        for (const auto& table : InputManager_->GetInputTables()) {
            auto columns = getColumns(*InputQuerySpec_->Query->GetReadSchema(), *table->Schema);
            if (columns) {
                table->Path.SetColumns(*columns);
            }
        }
    }

    for (const auto& table : InputManager_->GetInputTables()) {
        if (auto tableQueryString = table->Path.GetInputQuery()) {
            auto query = PrepareJobQuery(
                *tableQueryString,
                spec.InputSchema ? New<TTableSchema>(*spec.InputSchema) : table->Schema,
                failOnExternalFunctions);
            table->InputQuerySpec.emplace(std::move(query), externalCGInfo, spec.InputQueryFilterOptions);
            bool allowTimestampColumns = table->Path.GetVersionedReadOptions().ReadMode == EVersionedIOMode::LatestTimestamp;
            validateQuery(table->InputQuerySpec->Query, allowTimestampColumns);

            if (table->InputQuerySpec->Query->ProjectClause) {
                THROW_ERROR_EXCEPTION("Per-table \"input_query\" does not support projections");
            }
        }
    }
}

void TOperationControllerBase::WriteInputQueryToJobSpec(TJobSpecExt* jobSpecExt)
{
    ToProto(jobSpecExt->mutable_input_query_spec(), *InputQuerySpec_);
}

void TOperationControllerBase::CollectTotals()
{
    // This is the sum across all input chunks not accounting lower/upper read limits.
    TInputStatisticsCollector statisticsCollector;

    THashMap<TClusterName, i64> totalInputDataWeightPerCluster;

    for (const auto& table : InputManager_->GetInputTables()) {
        for (const auto& inputChunk : Concatenate(table->Chunks, table->HunkChunks)) {
            if (inputChunk->IsUnavailable(GetChunkAvailabilityPolicy())) {
                auto chunkId = inputChunk->GetChunkId();

                switch (Spec_->UnavailableChunkStrategy) {
                    case EUnavailableChunkAction::Fail:
                        THROW_ERROR_EXCEPTION("Input chunk %v is unavailable",
                            chunkId);

                    case EUnavailableChunkAction::Skip:
                        YT_TLOG_TRACE("Skipping unavailable chunk")
                            .With("ChunkId", chunkId);
                        continue;

                    case EUnavailableChunkAction::Wait:
                        // Do nothing.
                        break;

                    default:
                        YT_ABORT();
                }
            }

            totalInputDataWeightPerCluster[table->ClusterName] += inputChunk->GetDataWeight();

            statisticsCollector.AddChunk(inputChunk, table->IsPrimary());
        }
    }

    UpdateEstimatedInputStatistics(std::move(statisticsCollector).Finish());

    for (const auto& [clusterName, dataWeight] : totalInputDataWeightPerCluster) {
        if (IsLocal(clusterName)) {
            continue;
        }
        const auto& remoteClusterName = *clusterName.Underlying();
        auto clusterConfig = GetOrCrash(Config_->RemoteOperations, remoteClusterName);
        if (clusterConfig->MaxTotalDataWeight && *clusterConfig->MaxTotalDataWeight < dataWeight) {
            THROW_ERROR_EXCEPTION(
                "Total estimated input data weight from cluster %Qv is too large",
                clusterName)
                .With("estimated_data_weight", dataWeight)
                .With("max_data_weight", *clusterConfig->MaxTotalDataWeight);
        }
    }
}

void TOperationControllerBase::UpdateEstimatedInputStatistics(const TInputStatistics& newStatisticsEstimate)
{
    if (!EstimatedInputStatistics_.has_value()) {
        YT_TLOG_INFO("Estimated input totals collected")
            .With("EstimatedInputStatistics", newStatisticsEstimate);
        EstimatedInputStatistics_ = newStatisticsEstimate;
        return;
    }

    if (newStatisticsEstimate != *EstimatedInputStatistics_) {
        YT_TLOG_INFO("Estimated input statistics updated")
            .With("NewEstimatedInputStatistics", newStatisticsEstimate)
            .With("OldEstimatedInputStatistics", EstimatedInputStatistics_);
        EstimatedInputStatistics_ = newStatisticsEstimate;
    }
}

bool TOperationControllerBase::HasJournalNbdDiskRequests() const
{
    return Options_->UserJob->JournalNbd->Enable && HasNbdDiskRequests(GetUserJobSpecs());
}

bool TOperationControllerBase::IsJournalNbdEnabled() const
{
    // Options are not snapshotted and may change before revive; the transaction is
    // started at clean start iff journal NBD is enabled and is reattached on revive.
    return static_cast<bool>(JournalNbdTransaction_);
}

bool TOperationControllerBase::HasDiskRequestsWithSpecifiedAccount() const
{
    return std::ranges::any_of(
        GetUserJobSpecs(),
        [] (const auto& userJobSpec) {
            return std::ranges::any_of(
                userJobSpec->Volumes,
                [] (const auto& volume) {
                    if (!volume.second->DiskRequest) {
                        return false;
                    }

                    auto diskRequest = volume.second->DiskRequest->template TryGetConcrete<TDiskRequestConfig>();
                    return diskRequest && diskRequest->Account;
                });
        });
}

void TOperationControllerBase::InitAccountResourceUsageLeases()
{
    THashSet<std::string> accounts;

    for (const auto& userJobSpec : GetUserJobSpecs()) {
        for (const auto& [_, volume] : userJobSpec->Volumes) {
            if (!volume->DiskRequest || volume->DiskRequest->GetType() == NExecNode::EVolumeType::Tmpfs) {
                continue;
            }

            if (auto diskRequest = volume->DiskRequest->template TryGetConcrete<TDiskRequestConfig>()) {
                auto mediumDirectory = GetMediumDirectory();
                if (!diskRequest->MediumName) {
                    continue;
                }
                auto mediumName = *diskRequest->MediumName;
                auto mediumDescriptor = mediumDirectory->FindByName(mediumName);
                if (!mediumDescriptor) {
                    THROW_ERROR_EXCEPTION("Unknown medium %Qv", mediumName);
                }
                diskRequest->MediumIndex = mediumDescriptor->GetIndex();

                if (Config_->ObligatoryAccountMedia.contains(mediumName)) {
                    if (!diskRequest->Account) {
                        THROW_ERROR_EXCEPTION("Account must be specified for disk request with given medium")
                            .With("medium_name", mediumName);
                    }
                }
                if (Config_->DeprecatedMedia.contains(mediumName) &&
                    volume->DiskRequest->GetType() != NExecNode::EVolumeType::Nbd)
                {
                    THROW_ERROR_EXCEPTION("Medium is deprecated to be used in disk requests")
                        .With("medium_name", mediumName);
                }
                // The node creates journal NBD chunks as root, charging them to the account directly with no lease.
                bool isJournalNbd = volume->DiskRequest->GetType() == NExecNode::EVolumeType::Nbd &&
                    IsJournalNbdEnabled();
                if (diskRequest->Account && !isJournalNbd) {
                    accounts.insert(*diskRequest->Account);
                }

                if (volume->DiskRequest->GetType() == NExecNode::EVolumeType::Nbd) {
                    // Allow only NBD media.
                    if (!Config_->NbdMedia.contains(mediumName)) {
                        THROW_ERROR_EXCEPTION("Inappropriate medium for NBD")
                            .With("medium_name", mediumName);
                    }
                    ValidateMediumPermission(mediumName, EPermission::Use);
                    if (isJournalNbd && diskRequest->Account) {
                        ValidateAccountPermission(*diskRequest->Account, EPermission::Use);
                    }
                }
            }
        }
    }

    EnableMasterResourceUsageAccounting_ = Config_->EnableMasterResourceUsageAccounting;
    if (EnableMasterResourceUsageAccounting_) {
        // TODO(ignat): use batching here.
        for (const auto& account : accounts) {
            try {
                ValidateAccountPermission(account, EPermission::Use);

                auto proxy = CreateObjectServiceWriteProxy(OutputClient_);

                auto req = TMasterYPathProxy::CreateObject();
                SetPrerequisites(req, TPrerequisiteOptions{
                    .PrerequisiteTransactionIds = {InputTransactions_->GetLocalInputTransactionId()},
                });

                req->set_type(ToProto(EObjectType::AccountResourceUsageLease));

                auto attributes = CreateEphemeralAttributes();
                attributes->Set("account", account);
                attributes->Set("transaction_id", InputTransactions_->GetLocalInputTransactionId());
                ToProto(req->mutable_object_attributes(), *attributes);

                auto rsp = WaitFor(proxy.Execute(req))
                    .ValueOrThrow();

                AccountResourceUsageLeaseMap_[account] = {
                    .LeaseId = FromProto<TAccountResourceUsageLeaseId>(rsp->object_id()),
                    .DiskQuota = TDiskQuota(),
                };
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION("Failed to create account resource usage lease")
                    .With("account", account)
                    .With(ex);
            }
        }
    }
}

void TOperationControllerBase::CustomPrepare()
{ }

void TOperationControllerBase::CustomMaterialize()
{ }

void TOperationControllerBase::InferInputRanges()
{
    auto yielder = CreatePeriodicYielder(PrepareYieldPeriod);

    if (!InputQuerySpec_ && !AnyOf(InputManager_->GetInputTables(), [] (const auto& table) { return table->InputQuerySpec; })) {
        return;
    }

    YT_TLOG_INFO("Inferring ranges for input tables");

    TQueryOptions queryOptions;
    queryOptions.VerboseLogging = true;
    queryOptions.RangeExpansionLimit = Config_->MaxRangesOnTable;

    auto hasDescSortOrder = [] (const auto& table) {
        for (const auto& column : table->Schema->Columns()) {
            if (column.SortOrder() == ESortOrder::Descending) {
                return true;
            }
        }

        return false;
    };

    for (const auto& table : InputManager_->GetInputTables()) {
        yielder.TryYield();

        auto ranges = table->Path.GetNewRanges(table->Comparator, table->Schema->GetKeyColumnTypes());

        // XXX(max42): does this ever happen?
        if (ranges.empty()) {
            continue;
        }

        if (!table->Schema->IsSorted()) {
            continue;
        }

        // TODO(psushin): fix range inferrer to work with desc sort order columns.
        if (hasDescSortOrder(table)) {
            continue;
        }

        const auto& inputQuerySpec = table->InputQuerySpec ? table->InputQuerySpec : InputQuerySpec_;
        if (!inputQuerySpec) {
            continue;
        }

        auto inferredRanges = CreateRangeInferrer(
            inputQuerySpec->Query->WhereClause,
            table->Schema,
            table->Schema->GetKeyColumns(),
            Host_->GetClient()->GetNativeConnection()->GetColumnEvaluatorCache(),
            GetBuiltinRangeExtractors(),
            queryOptions);


        std::vector<TReadRange> resultRanges;
        for (const auto& range : ranges) {
            yielder.TryYield();

            auto legacyRange = ReadRangeToLegacyReadRange(range);
            auto lowerInitial = legacyRange.LowerLimit().HasLegacyKey()
                ? legacyRange.LowerLimit().GetLegacyKey()
                : MinKey();
            auto upperInitial = legacyRange.UpperLimit().HasLegacyKey()
                ? legacyRange.UpperLimit().GetLegacyKey()
                : MaxKey();

            auto subrange = CropItems(
                TRange(inferredRanges),
                [&] (auto it) {
                    return !(lowerInitial < it->second);
                },
                [&] (auto it) {
                    return it->first < upperInitial;
                });

            if (!subrange.Empty()) {
                auto lower = std::max<TUnversionedRow>(subrange.Front().first, lowerInitial);
                auto upper = std::min<TUnversionedRow>(subrange.Back().second, upperInitial);

                ForEachRange(subrange, TRowRange(lower, upper), [&] (auto item) {
                    auto [lower, upper] = item;

                    auto inferredRange = legacyRange;
                    inferredRange.LowerLimit().SetLegacyKey(TLegacyOwningKey(lower));
                    inferredRange.UpperLimit().SetLegacyKey(TLegacyOwningKey(upper));
                    resultRanges.push_back(ReadRangeFromLegacyReadRange(inferredRange, table->Comparator.GetLength()));
                });
            }
        }
        table->Path.SetRanges(resultRanges);

        YT_TLOG_DEBUG("Input table ranges inferred")
            .With("Path", table->GetPath())
            .With("RangeCount", ranges.size())
            .With("InferredRangeCount", resultRanges.size());
    }
}

EPermission TOperationControllerBase::GetInputTablePermission() const
{
    return EPermission::Read;
}

TError TOperationControllerBase::GetAutoMergeError() const
{
    return TError("Automatic output merge is not supported for %Qlv operations", OperationType_);
}

TError TOperationControllerBase::GetUseChunkSliceStatisticsError() const
{
    return TError("Fetching chunk slice statistics is not supported for %Qlv operations", OperationType_);
}

void TOperationControllerBase::FillPrepareResult(TOperationControllerPrepareResult* result)
{
    result->Attributes = BuildYsonStringFluently<EYsonType::MapFragment>()
        .Do(BIND(&TOperationControllerBase::BuildPrepareAttributes, Unretained(this)))
        .Finish();
}

std::vector<TDataSlicePtr> TOperationControllerBase::CollectPrimaryVersionedDataSlices(i64 sliceSize)
{
    auto createScraperForFetcher = [&] (const TClusterName& clusterName) -> IFetcherChunkScraperPtr {
        if (Spec_->UnavailableChunkStrategy == EUnavailableChunkAction::Wait) {
            return DataSliceFetcherChunkScrapers_.emplace_back(InputManager_->CreateFetcherChunkScraper(clusterName));
        }
        return {};
    };

    i64 totalDataWeightBefore = 0;

    std::vector<TFuture<void>> asyncResults;
    std::vector<TComparator> comparators;
    std::vector<IChunkSliceFetcherPtr> fetchers;

    for (const auto& table : InputManager_->GetInputTables()) {
        if (!table->IsForeign() && table->Dynamic && table->Schema->IsSorted()) {
            // NB(arkady-e1ppa): We create scaper in thread_pool
            // but fetcher in cancelable control invoker
            // because the latter protects RowBuffer.
            auto fetcher = CreateChunkSliceFetcher(
                Config_->ChunkSliceFetcher,
                InputManager_->GetNodeDirectory(table->ClusterName),
                GetCancelableInvoker(),
                createScraperForFetcher(table->ClusterName),
                InputManager_->GetClient(table->ClusterName),
                RowBuffer_,
                Logger);

            YT_VERIFY(table->Comparator);

            for (const auto& chunk : table->Chunks) {
                if (chunk->IsUnavailable(GetChunkAvailabilityPolicy()) &&
                    Spec_->UnavailableChunkStrategy == EUnavailableChunkAction::Skip)
                {
                    continue;
                }

                auto chunkSlice = CreateInputChunkSlice(chunk, RowBuffer_, table->Comparator);
                InferLimitsFromBoundaryKeys(chunkSlice, RowBuffer_, /*keyColumnCount*/ std::nullopt, table->Comparator);
                auto dataSlice = CreateUnversionedInputDataSlice(chunkSlice);
                dataSlice->SetInputStreamIndex(InputStreamDirectory_.GetInputStreamIndex(dataSlice->GetTableIndex(), dataSlice->GetRangeIndex()));
                fetcher->AddDataSliceForSlicing(dataSlice, table->Comparator, sliceSize, /*sliceByKeys*/ true, /*minManiacDataWeight*/ std::nullopt);
                totalDataWeightBefore += dataSlice->GetDataWeight();
            }

            asyncResults.emplace_back(fetcher->Fetch());
            fetchers.emplace_back(std::move(fetcher));
            comparators.push_back(table->Comparator);
        }
    }

    YT_TLOG_INFO("Collecting primary versioned data slices");

    WaitFor(AllSucceeded(asyncResults))
        .ThrowOnError();

    i64 totalDataSliceCount = 0;
    i64 totalDataWeightAfter = 0;

    std::vector<TDataSlicePtr> result;
    for (const auto& [fetcher, comparator] : Zip(fetchers, comparators)) {
        auto dataSlices = CombineVersionedChunkSlices(fetcher->GetChunkSlices(), comparator);
        for (auto& dataSlice : dataSlices) {
            YT_TLOG_TRACE("Added dynamic table slice")
                .With("TablePath", InputManager_->GetInputTables()[dataSlice->GetTableIndex()]->GetPath())
                .WithFormat("Range", "%v..%v", dataSlice->LowerLimit(), dataSlice->UpperLimit())
                .With("ChunkIds", dataSlice->ChunkSlices);

            dataSlice->SetInputStreamIndex(InputStreamDirectory_.GetInputStreamIndex(dataSlice->GetTableIndex(), dataSlice->GetRangeIndex()));
            totalDataWeightAfter += dataSlice->GetDataWeight();
            result.emplace_back(std::move(dataSlice));
            ++totalDataSliceCount;
        }
    }

    for (auto& fetcher : fetchers) {
        VerifyEventualExpiration(std::move(fetcher), Logger);
    }

    YT_TLOG_INFO("Collected versioned data slices")
        .With("Count", totalDataSliceCount)
        .WithFormat("DataWeight", "%v -> %v", totalDataWeightBefore, totalDataWeightAfter);

    if (Spec_->AdjustDynamicTableDataSlices) {
        double scaleFactor = totalDataWeightBefore / std::max<double>(1.0, totalDataWeightAfter);
        i64 totalDataWeightAdjusted = 0;
        for (const auto& dataSlice : result) {
            for (const auto& chunkSlice : dataSlice->ChunkSlices) {
                chunkSlice->ApplySamplingSelectivityFactor(scaleFactor);
            }
            totalDataWeightAdjusted += dataSlice->GetDataWeight();
        }
        YT_TLOG_INFO("Adjusted dynamic table data slices")
            .With("AdjutedDataWeight", totalDataWeightAdjusted);
    }

    DataSliceFetcherChunkScrapers_.clear();

    return result;
}

std::vector<TDataSlicePtr> TOperationControllerBase::CollectPrimaryInputDataSlices(i64 versionedSliceSize)
{
    std::vector<std::vector<TDataSlicePtr>> dataSlicesByTableIndex(InputManager_->GetInputTables().size());

    i64 unversionedSliceCount = 0;
    i64 versionedSliceCount = 0;

    auto periodicYielder = CreatePeriodicYielder(PrepareYieldPeriod);

    for (const auto& chunk : InputManager_->CollectPrimaryUnversionedChunks()) {
        const auto& inputTable = InputManager_->GetInputTables()[chunk->GetTableIndex()];
        auto dataSlice = CreateUnversionedInputDataSlice(CreateInputChunkSlice(chunk, RowBuffer_, inputTable->Comparator));
        dataSlice->SetInputStreamIndex(InputStreamDirectory_.GetInputStreamIndex(chunk->GetTableIndex(), chunk->GetRangeIndex()));

        dataSlicesByTableIndex[dataSlice->GetTableIndex()].emplace_back(std::move(dataSlice));
        ++unversionedSliceCount;

        periodicYielder.TryYield();
    }

    for (auto& dataSlice : CollectPrimaryVersionedDataSlices(versionedSliceSize)) {
        dataSlicesByTableIndex[dataSlice->GetTableIndex()].emplace_back(std::move(dataSlice));
        ++versionedSliceCount;

        periodicYielder.TryYield();
    }

    YT_TLOG_INFO("Primary input data slices collected")
        .With("UnversionedSliceCount", unversionedSliceCount)
        .With("VersionedSliceCount", versionedSliceCount);

    std::vector<TDataSlicePtr> dataSlices;
    std::ranges::move(dataSlicesByTableIndex | std::views::join, std::back_inserter(dataSlices));

    return dataSlices;
}

std::vector<std::deque<TDataSlicePtr>> TOperationControllerBase::CollectForeignInputDataSlices(int foreignKeyColumnCount) const
{
    std::vector<std::deque<TDataSlicePtr>> result;
    for (const auto& table : InputManager_->GetInputTables()) {
        if (table->IsForeign()) {
            result.emplace_back();

            if (table->Dynamic && table->Schema->IsSorted()) {
                std::vector<TInputChunkSlicePtr> chunkSlices;
                chunkSlices.reserve(table->Chunks.size());
                YT_VERIFY(table->Comparator);
                for (const auto& chunkSpec : table->Chunks) {
                    auto chunkSlice = CreateInputChunkSlice(chunkSpec, RowBuffer_, table->Comparator);
                    InferLimitsFromBoundaryKeys(chunkSlice, RowBuffer_, /*keyColumnCount*/ std::nullopt, table->Comparator);
                    chunkSlices.emplace_back(std::move(chunkSlice));
                }

                YT_VERIFY(table->Comparator);
                auto dataSlices = CombineVersionedChunkSlices(chunkSlices, table->Comparator);
                for (auto& dataSlice : dataSlices) {
                    dataSlice->SetInputStreamIndex(InputStreamDirectory_.GetInputStreamIndex(dataSlice->GetTableIndex(), dataSlice->GetRangeIndex()));

                    if (IsUnavailable(dataSlice, GetChunkAvailabilityPolicy())) {
                        switch (Spec_->UnavailableChunkStrategy) {
                            case EUnavailableChunkAction::Skip:
                                continue;

                            case EUnavailableChunkAction::Wait:
                                // Do nothing.
                                break;

                            default:
                                YT_ABORT();
                        }
                    }
                    result.back().push_back(dataSlice);
                }
            } else {
                for (const auto& inputChunk : table->Chunks) {
                    if (inputChunk->IsUnavailable(GetChunkAvailabilityPolicy())) {
                        switch (Spec_->UnavailableChunkStrategy) {
                            case EUnavailableChunkAction::Skip:
                                continue;

                            case EUnavailableChunkAction::Wait:
                                // Do nothing.
                                break;

                            default:
                                YT_ABORT();
                        }
                    }
                    YT_VERIFY(table->Comparator);
                    auto chunkSlice = CreateInputChunkSlice(inputChunk, RowBuffer_, table->Comparator);
                    auto& dataSlice = result.back().emplace_back(CreateUnversionedInputDataSlice(CreateInputChunkSlice(
                        *chunkSlice,
                        table->Comparator,
                        TKeyBound::FromRow() >= GetKeyPrefix(inputChunk->BoundaryKeys()->MinKey.Get(), foreignKeyColumnCount, RowBuffer_),
                        TKeyBound::FromRow() <= GetKeyPrefix(inputChunk->BoundaryKeys()->MaxKey.Get(), foreignKeyColumnCount, RowBuffer_))));
                    dataSlice->SetInputStreamIndex(InputStreamDirectory_.GetInputStreamIndex(dataSlice->GetTableIndex(), dataSlice->GetRangeIndex()));

                    YT_VERIFY(table->Comparator);
                }
            }
        }
    }
    return result;
}

bool TOperationControllerBase::InputHasVersionedTables() const
{
    return std::ranges::any_of(
        InputManager_->GetInputTables(),
        [] (const auto& table) { return table->Dynamic && table->Schema->IsSorted(); });
}

bool TOperationControllerBase::InputHasReadLimits() const
{
    return std::ranges::any_of(
        InputManager_->GetInputTables(),
        [] (const auto& table) { return table->Path.HasNontrivialRanges(); });
}

bool TOperationControllerBase::InputHasDynamicStores() const
{
    return std::ranges::any_of(
        InputManager_->GetInputTables()
        | std::views::filter(&TInputTable::Dynamic)
        | std::views::transform(&TInputTable::Chunks)
        | std::views::join,
        &TInputChunk::IsDynamicStore);
}

bool TOperationControllerBase::IsLocalityEnabled() const
{
    YT_VERIFY(EstimatedInputStatistics_);
    return Config_->EnableLocality
        && EstimatedInputStatistics_->DataWeight > Spec_->MinLocalityInputDataWeight
        && Options_->AllowLocality;
}

std::string TOperationControllerBase::GetLoggingProgress() const
{
    return Format(
        "{JobCounter: %v, ControllerPendingJobCount: %v, UnavailableInputChunks: %v}",
        GetTotalJobCounter(),
        GetPendingJobCount(),
        GetUnavailableInputChunkCount());
}

void TOperationControllerBase::ExtractInterruptDescriptor(TCompletedJobSummary& jobSummary, const TJobletPtr& joblet) const
{
    const auto& jobResultExt = jobSummary.GetJobResultExt();

    std::vector<TDataSliceDescriptor> unreadDataSliceDescriptors;
    std::vector<TDataSliceDescriptor> readDataSliceDescriptors;
    if (jobResultExt.unread_chunk_specs_size() > 0) {
        FromProto(
            &unreadDataSliceDescriptors,
            jobResultExt.unread_chunk_specs(),
            jobResultExt.chunk_spec_count_per_unread_data_slice(),
            jobResultExt.virtual_row_index_per_unread_data_slice());
    }
    if (jobResultExt.read_chunk_specs_size() > 0) {
        FromProto(
            &readDataSliceDescriptors,
            jobResultExt.read_chunk_specs(),
            jobResultExt.chunk_spec_count_per_read_data_slice(),
            jobResultExt.virtual_row_index_per_read_data_slice());
    }

    auto extractDataSlice = [&] (const TDataSliceDescriptor& dataSliceDescriptor) {
        std::vector<TInputChunkSlicePtr> chunkSliceList;
        chunkSliceList.reserve(dataSliceDescriptor.ChunkSpecs.size());

        // TODO(gritukan): One day we will do interrupts in non-input tasks.
        TComparator comparator;
        if (joblet->Task->GetIsInput()) {
            comparator = GetInputTable(dataSliceDescriptor.GetDataSourceIndex())->Comparator;
        }

        bool dynamic = InputManager_->GetInputTables()[dataSliceDescriptor.GetDataSourceIndex()]->Dynamic;
        for (const auto& protoChunkSpec : dataSliceDescriptor.ChunkSpecs) {
            auto chunkId = FromProto<TChunkId>(protoChunkSpec.chunk_id());
            auto chunkSlice = New<TInputChunkSlice>(
                InputManager_->GetInputChunk(chunkId, protoChunkSpec.chunk_index()),
                RowBuffer_,
                protoChunkSpec,
                comparator);
            if (!dynamic && comparator) {
                InferLimitsFromBoundaryKeys(chunkSlice, RowBuffer_, /*keyColumnCount*/ std::nullopt, comparator);
            }
            chunkSliceList.emplace_back(std::move(chunkSlice));
        }
        TDataSlicePtr dataSlice;
        // XXX(coteeq): Should check for unversionedness rather than dynamicity.
        if (dynamic) {
            dataSlice = CreateVersionedInputDataSlice(chunkSliceList);
        } else {
            YT_VERIFY(chunkSliceList.size() == 1);
            dataSlice = CreateUnversionedInputDataSlice(chunkSliceList[0]);
        }

        if (comparator) {
            InferLimitsFromBoundaryKeys(dataSlice, RowBuffer_, comparator);
        }

        dataSlice->SetInputStreamIndex(InputStreamDirectory_.GetInputStreamIndex(dataSlice->GetTableIndex(), dataSlice->GetRangeIndex()));
        dataSlice->Tag = dataSliceDescriptor.GetTag();
        return dataSlice;
    };

    for (const auto& dataSliceDescriptor : unreadDataSliceDescriptors) {
        jobSummary.UnreadInputDataSlices.emplace_back(extractDataSlice(dataSliceDescriptor));
    }
    for (const auto& dataSliceDescriptor : readDataSliceDescriptors) {
        jobSummary.ReadInputDataSlices.emplace_back(extractDataSlice(dataSliceDescriptor));
    }
}

TSortColumns TOperationControllerBase::CheckInputTablesSorted(
    const TSortColumns& sortColumns,
    const std::function<bool(const TInputTablePtr& table)>& inputTableFilter)
{
    YT_VERIFY(!InputManager_->GetInputTables().empty());
    auto filteredInputTables = InputManager_->GetInputTables() | std::views::filter(inputTableFilter);

    for (const auto& table : filteredInputTables) {
        if (!table->Schema->IsSorted()) {
            THROW_ERROR_EXCEPTION("Input table %v is not sorted",
                table->GetPath());
        }
    }

    auto validateColumnFilter = [] (const TInputTablePtr& table, const TSortColumns& sortColumns) {
        auto columns = table->Path.GetColumns();
        if (!columns) {
            return;
        }

        auto columnSet = THashSet<std::string>(columns->begin(), columns->end());
        for (const auto& sortColumn : sortColumns) {
            if (!columnSet.contains(sortColumn.Name)) {
                THROW_ERROR_EXCEPTION("Column filter for input table %v must include key column %Qv",
                    table->GetPath(),
                    sortColumn.Name);
            }
        }
    };

    if (!sortColumns.empty()) {
        for (const auto& table : filteredInputTables) {
            if (!CheckSortColumnsCompatible(table->Schema->GetSortColumns(), sortColumns)) {
                THROW_ERROR_EXCEPTION("Input table %v is sorted by columns %v that are not compatible "
                    "with the requested columns %v",
                    table->GetPath(),
                    table->Schema->GetSortColumns(),
                    sortColumns);
            }
            validateColumnFilter(table, sortColumns);
        }
        return sortColumns;
    }

    YT_VERIFY(!std::ranges::empty(filteredInputTables));

    const auto& referenceTable = *std::begin(filteredInputTables);
    for (const auto& table : filteredInputTables | std::views::drop(/*count*/ 1)) {
        if (table->Schema->GetSortColumns() != referenceTable->Schema->GetSortColumns()) {
            THROW_ERROR_EXCEPTION("Sort columns do not match: input table %v is sorted by columns %v "
                "while input table %v is sorted by columns %v",
                table->GetPath(),
                table->Schema->GetSortColumns(),
                referenceTable->GetPath(),
                referenceTable->Schema->GetSortColumns());
        }
        validateColumnFilter(table, referenceTable->Schema->GetSortColumns());
    }
    return referenceTable->Schema->GetSortColumns();
}

bool TOperationControllerBase::CheckKeyColumnsCompatible(
    const TKeyColumns& fullColumns,
    const TKeyColumns& prefixColumns)
{
    if (fullColumns.size() < prefixColumns.size()) {
        return false;
    }

    return std::equal(prefixColumns.begin(), prefixColumns.end(), fullColumns.begin());
}

bool TOperationControllerBase::CheckSortColumnsCompatible(
    const TSortColumns& fullColumns,
    const TSortColumns& prefixColumns)
{
    if (fullColumns.size() < prefixColumns.size()) {
        return false;
    }

    return std::equal(prefixColumns.begin(), prefixColumns.end(), fullColumns.begin());
}

bool TOperationControllerBase::ShouldVerifySortedOutput() const
{
    return true;
}


bool TOperationControllerBase::IsOrderedOutputRequired() const
{
    return false;
}

std::vector<TChunkTreeId> TOperationControllerBase::GetOutputChunkTreesInOrder(const TOutputTablePtr& /*table*/) const
{
    YT_UNIMPLEMENTED();
}

EChunkAvailabilityPolicy TOperationControllerBase::GetChunkAvailabilityPolicy() const
{
    return Spec_->ChunkAvailabilityPolicy;
}

bool TOperationControllerBase::IsBoundaryKeysFetchEnabled() const
{
    return false;
}

void TOperationControllerBase::RegisterLivePreviewTable(std::string name, const TOutputTablePtr& table)
{
    // COMPAT(galtsev)
    if (name.empty()) {
        return;
    }

    if (table->Dynamic) {
        return;
    }

    auto schema = table->TableUploadOptions.TableSchema.Get();
    LivePreviews_->emplace(
        // TODO(babenko): drop cast once TLivePreviewMap key accepts std::string
        TString(name),
        New<TLivePreview>(std::move(schema), OutputNodeDirectory_, Logger, OperationId_, name, table->Path.GetPath()));
    table->LivePreviewTableName = std::move(name);
}

void TOperationControllerBase::AttachToIntermediateLivePreview(TInputChunkPtr chunk)
{
    if (IsLegacyIntermediateLivePreviewSupported()) {
        AttachToLivePreview(chunk->GetChunkId(), IntermediateTable_->LivePreviewTableId);
    }
    AttachToLivePreview(IntermediateTable_->LivePreviewTableName, chunk);
}

void TOperationControllerBase::AttachToLivePreview(
    TChunkTreeId chunkTreeId,
    NCypressClient::TNodeId tableId)
{
    YT_UNUSED_FUTURE(Host_->AttachChunkTreesToLivePreview(
        AsyncTransaction_->GetId(),
        tableId,
        {chunkTreeId}));
}

void TOperationControllerBase::AttachToLivePreview(
    TStringBuf tableName,
    TInputChunkPtr chunk)
{
    // COMPAT(galtsev)
    if (tableName.empty()) {
        return;
    }

    if (LivePreviews_->contains(tableName)) {
        auto result = (*LivePreviews_)[tableName]->TryInsertChunk(chunk);
        if (!result.IsOK()) {
            static constexpr auto Message = "Error registering a chunk in a live preview";
            if (Config_->FailOperationOnErrorsInLivePreview) {
                THROW_ERROR_EXCEPTION(Message)
                    .With("table_name", tableName)
                    .With("chunk_id", chunk->GetChunkId());
            }
            YT_TLOG_WARNING(Message)
                .With("TableName", tableName)
                .With("ChunkId", chunk->GetChunkId())
                .With(result);
        }
    }
}

void TOperationControllerBase::AttachToLivePreview(
    TStringBuf tableName,
    const TChunkStripePtr& stripe)
{
    for (const auto& dataSlice : stripe->DataSlices()) {
        for (const auto& chunkSlice : dataSlice->ChunkSlices) {
            AttachToLivePreview(tableName, chunkSlice->GetInputChunk());
        }
    }
}

void TOperationControllerBase::RegisterStderr(const TJobletPtr& joblet, const TJobSummary& jobSummary)
{
    if (!joblet->StderrTableChunkListId) {
        return;
    }

    YT_VERIFY(StderrTable_);

    const auto& chunkListId = joblet->StderrTableChunkListId;

    const auto& jobResultExt = jobSummary.GetJobResultExt();

    YT_VERIFY(jobResultExt.has_stderr_result());

    const auto& stderrResult = jobResultExt.stderr_result();
    if (stderrResult.empty()) {
        return;
    }
    auto key = BuildBoundaryKeysFromOutputResult(stderrResult, StderrTable_->GetStreamDescriptorTemplate(), RowBuffer_);
    if (!key.MinKey || key.MinKey.GetLength() == 0 || !key.MaxKey || key.MaxKey.GetLength() == 0) {
        YT_TLOG_DEBUG("Dropping empty stderr chunk tree")
            .With("JobId", joblet->JobId)
            .With("NodeAddress", NNodeTrackerClient::GetDefaultAddress(joblet->NodeDescriptor.Addresses))
            .With("ChunkListId", chunkListId);
        return;
    }

    for (const auto& chunkSpec : stderrResult.chunk_specs()) {
        RegisterOutputChunkReplicas(jobSummary, chunkSpec);

        YT_VERIFY(!chunkSpec.has_lower_limit());
        YT_VERIFY(!chunkSpec.has_upper_limit());
        auto chunk = New<TInputChunk>(chunkSpec);
        chunk->BoundaryKeys() = std::make_unique<TOwningBoundaryKeys>(TOwningBoundaryKeys{
            .MinKey = FromProto<TLegacyOwningKey>(stderrResult.min()),
            .MaxKey = FromProto<TLegacyOwningKey>(stderrResult.max()),
        });
        AttachToLivePreview(StderrTable_->LivePreviewTableName, chunk);
        RegisterLivePreviewChunk(TDataFlowGraph::StderrDescriptor, /*index*/ 0, chunk);
    }

    StderrTable_->OutputChunkTreeIds.emplace_back(key, chunkListId);

    YT_TLOG_DEBUG("Stderr chunk tree registered")
        .With("JobId", joblet->JobId)
        .With("NodeAddress", NNodeTrackerClient::GetDefaultAddress(joblet->NodeDescriptor.Addresses))
        .With("ChunkListId", chunkListId)
        .With("ChunkCount", stderrResult.chunk_specs().size());
}

void TOperationControllerBase::RegisterCores(const TJobletPtr& joblet, const TJobSummary& jobSummary)
{
    if (!joblet->CoreTableChunkListId) {
        return;
    }

    YT_VERIFY(CoreTable_);

    const auto& chunkListId = joblet->CoreTableChunkListId;

    const auto* jobResultExt = jobSummary.FindJobResultExt();
    if (!jobResultExt) {
        return;
    }

    for (const auto& coreInfo : jobResultExt->core_infos()) {
        YT_TLOG_DEBUG("Core file")
            .With("JobId", joblet->JobId)
            .With("ProcessId", coreInfo.process_id())
            .With("ExecutableName", coreInfo.executable_name())
            .With("Size", coreInfo.size())
            .With("Error", coreInfo.has_error() ? FromProto<TError>(coreInfo.error()) : TError())
            .With("Cuda", coreInfo.cuda());
    }

    if (!jobResultExt->has_core_result()) {
        return;
    }
    const auto& coreResult = jobResultExt->core_result();
    if (coreResult.empty()) {
        return;
    }
    auto key = BuildBoundaryKeysFromOutputResult(coreResult, CoreTable_->GetStreamDescriptorTemplate(), RowBuffer_);
    if (!key.MinKey || key.MinKey.GetLength() == 0 || !key.MaxKey || key.MaxKey.GetLength() == 0) {
        YT_TLOG_DEBUG("Dropping empty core chunk tree")
            .With("JobId", joblet->JobId)
            .With("NodeAddress", NNodeTrackerClient::GetDefaultAddress(joblet->NodeDescriptor.Addresses))
            .With("ChunkListId", chunkListId);
        return;
    }
    CoreTable_->OutputChunkTreeIds.emplace_back(key, chunkListId);

    for (const auto& chunkSpec : coreResult.chunk_specs()) {
        RegisterOutputChunkReplicas(jobSummary, chunkSpec);

        YT_VERIFY(!chunkSpec.has_lower_limit());
        YT_VERIFY(!chunkSpec.has_upper_limit());
        auto chunk = New<TInputChunk>(chunkSpec);
        chunk->BoundaryKeys() = std::make_unique<TOwningBoundaryKeys>(TOwningBoundaryKeys{
            .MinKey = FromProto<TLegacyOwningKey>(coreResult.min()),
            .MaxKey = FromProto<TLegacyOwningKey>(coreResult.max()),
        });
        AttachToLivePreview(CoreTable_->LivePreviewTableName, chunk);
        RegisterLivePreviewChunk(TDataFlowGraph::CoreDescriptor, /*index*/ 0, chunk);
    }

    YT_TLOG_DEBUG("Core chunk tree registered")
        .With("JobId", joblet->JobId)
        .With("NodeAddress", NNodeTrackerClient::GetDefaultAddress(joblet->NodeDescriptor.Addresses))
        .With("ChunkListId", chunkListId)
        .With("ChunkCount", coreResult.chunk_specs().size());
}

ITransactionPtr TOperationControllerBase::GetTransactionForOutputTable(const TOutputTablePtr& table) const
{
    if (table->OutputType == EOutputTableType::Output) {
        if (OutputCompletionTransaction_) {
            return OutputCompletionTransaction_;
        }
        return OutputTransaction_;
    }
    YT_VERIFY(table->OutputType == EOutputTableType::Stderr || table->OutputType == EOutputTableType::Core);
    if (DebugCompletionTransaction_) {
        return DebugCompletionTransaction_;
    }
    return DebugTransaction_;
}

void TOperationControllerBase::RegisterTeleportChunk(
    TInputChunkPtr chunk,
    TChunkStripeKey key,
    int tableIndex)
{
    auto& table = OutputTables_[tableIndex];

    if (table->TableUploadOptions.TableSchema->IsSorted() && ShouldVerifySortedOutput()) {
        YT_VERIFY(chunk->BoundaryKeys());
        YT_VERIFY(chunk->GetRowCount() > 0);
        YT_VERIFY(chunk->GetUniqueKeys() || !table->TableWriterOptions->ValidateUniqueKeys);

        NControllerAgent::NProto::TOutputResult resultBoundaryKeys;
        resultBoundaryKeys.set_empty(false);
        resultBoundaryKeys.set_sorted(true);
        resultBoundaryKeys.set_unique_keys(chunk->GetUniqueKeys());
        ToProto(resultBoundaryKeys.mutable_min(), chunk->BoundaryKeys()->MinKey);
        ToProto(resultBoundaryKeys.mutable_max(), chunk->BoundaryKeys()->MaxKey);

        key = TChunkStripeKey(
            BuildBoundaryKeysFromOutputResult(
                resultBoundaryKeys,
                StandardStreamDescriptors_[tableIndex],
                RowBuffer_));
    }

    table->OutputChunkTreeIds.emplace_back(key, chunk->GetChunkId());

    if (table->Dynamic) {
        table->OutputChunks.push_back(chunk);
    }

    if (IsLegacyOutputLivePreviewSupported()) {
        AttachToLivePreview(chunk->GetChunkId(), table->LivePreviewTableId);
    }
    if (GetOutputLivePreviewVertexDescriptor() == TDataFlowGraph::SinkDescriptor) {
        AttachToLivePreview(table->LivePreviewTableName, chunk);
    }

    RegisterOutputRows(chunk->GetRowCount(), tableIndex);

    TeleportedOutputRowCount_ += chunk->GetRowCount();

    YT_TLOG_DEBUG("Teleport chunk registered")
        .With("Table", tableIndex)
        .With("ChunkId", chunk->GetChunkId())
        .With("Key", key);
}

void TOperationControllerBase::RegisterRecoveryInfo(
    const TCompletedJobPtr& completedJob,
    const TChunkStripePtr& stripe)
{
    for (const auto& dataSlice : stripe->DataSlices()) {
        // NB: Intermediate slice must be trivial.
        auto chunkId = dataSlice->GetSingleUnversionedChunk()->GetChunkId();
        YT_VERIFY(ChunkOriginMap_.emplace(chunkId, completedJob).second);
    }

    IntermediateChunkScraper_->UpdateChunkSet();
}

TRowBufferPtr TOperationControllerBase::GetRowBuffer()
{
    return RowBuffer_;
}

TSnapshotCookie TOperationControllerBase::OnSnapshotStarted()
{
    YT_ASSERT_INVOKER_AFFINITY(InvokerPool_->GetInvoker(EOperationControllerQueue::Default));

    int snapshotIndex = SnapshotIndex_++;
    if (RecentSnapshotIndex_) {
        YT_TLOG_WARNING("Starting next snapshot without completing previous one")
            .With("SnapshotIndex", snapshotIndex);
    }
    RecentSnapshotIndex_ = snapshotIndex;

    CompletedJobIdsSnapshotCookie_ = CompletedJobIdsReleaseQueue_.Checkpoint();
    IntermediateStripeListSnapshotCookie_ = IntermediateStripeListReleaseQueue_.Checkpoint();
    ChunkTreeSnapshotCookie_ = ChunkTreeReleaseQueue_.Checkpoint();
    YT_TLOG_INFO("Storing snapshot cookies")
        .With("CompletedJobIdsSnapshotCookie", CompletedJobIdsSnapshotCookie_)
        .With("StripeListSnapshotCookie", IntermediateStripeListSnapshotCookie_)
        .With("ChunkTreeSnapshotCookie", ChunkTreeSnapshotCookie_)
        .With("SnapshotIndex", *RecentSnapshotIndex_);

    TSnapshotCookie result;
    result.SnapshotIndex = *RecentSnapshotIndex_;
    return result;
}

void TOperationControllerBase::SafeOnSnapshotCompleted(const TSnapshotCookie& cookie)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    // OnSnapshotCompleted should match the most recent OnSnapshotStarted.
    YT_VERIFY(RecentSnapshotIndex_);
    YT_VERIFY(cookie.SnapshotIndex == *RecentSnapshotIndex_);

    // Completed job ids.
    {
        auto headCookie = CompletedJobIdsReleaseQueue_.GetHeadCookie();
        auto jobIdsToRelease = CompletedJobIdsReleaseQueue_.Release(CompletedJobIdsSnapshotCookie_);
        YT_TLOG_INFO("Releasing jobs on snapshot completion")
            .With("SnapshotCookie", CompletedJobIdsSnapshotCookie_)
            .With("HeadCookie", headCookie)
            .With("JobCount", jobIdsToRelease.size())
            .With("SnapshotIndex", cookie.SnapshotIndex);
        ReleaseJobs(jobIdsToRelease);
    }

    // Stripe lists.
    {
        auto headCookie = IntermediateStripeListReleaseQueue_.GetHeadCookie();
        auto stripeListsToRelease = IntermediateStripeListReleaseQueue_.Release(IntermediateStripeListSnapshotCookie_);
        YT_TLOG_INFO("Releasing stripe lists")
            .With("SnapshotCookie", IntermediateStripeListSnapshotCookie_)
            .With("HeadCookie", headCookie)
            .With("StripeListCount", stripeListsToRelease.size())
            .With("SnapshotIndex", cookie.SnapshotIndex);

        for (const auto& stripeList : stripeListsToRelease) {
            auto chunks = GetStripeListChunks(stripeList);
            AddChunksToUnstageList(chunks);
            OnChunksReleased(stripeList->GetAggregateStatistics().ChunkCount);
        }
    }

    // Chunk trees.
    {
        auto headCookie = ChunkTreeReleaseQueue_.GetHeadCookie();
        auto chunkTreeIdsToRelease = ChunkTreeReleaseQueue_.Release(ChunkTreeSnapshotCookie_);
        YT_TLOG_INFO("Releasing chunk trees")
            .With("SnapshotCookie", ChunkTreeSnapshotCookie_)
            .With("HeadCookie", headCookie)
            .With("ChunkTreeCount", chunkTreeIdsToRelease.size())
            .With("SnapshotIndex", cookie.SnapshotIndex);

        Host_->AddChunkTreesToUnstageList(chunkTreeIdsToRelease, /*recursive*/ true);
    }

    RecentSnapshotIndex_.reset();
    LastSuccessfulSnapshotTime_ = TInstant::Now();
}

bool TOperationControllerBase::HasSnapshot() const
{
    return SnapshotIndex_.load();
}

void TOperationControllerBase::Dispose()
{
    YT_ASSERT_INVOKER_AFFINITY(InvokerPool_->GetInvoker(EOperationControllerQueue::Default));

    YT_VERIFY(IsFinished());

    YT_VERIFY(RunningJobCount_ == 0);

    // Check that all jobs released.
    YT_VERIFY(CompletedJobIdsReleaseQueue_.Checkpoint() == CompletedJobIdsReleaseQueue_.GetHeadCookie());
    {
        auto guard = Guard(JobMetricsDeltaPerTreeLock_);

        for (auto& [treeId, metrics] : JobMetricsDeltaPerTree_) {
            auto totalTime = GetOrCrash(TotalTimePerTree_, treeId);
            auto mainResourceConsumption = GetOrCrash(MainResourceConsumptionPerTree_, treeId);

            switch (State_) {
                case EControllerState::Completed:
                    metrics.Values()[EJobMetricName::TotalTimeOperationCompleted] = totalTime;
                    metrics.Values()[EJobMetricName::MainResourceConsumptionOperationCompleted] = mainResourceConsumption;
                    break;

                case EControllerState::Aborted:
                    metrics.Values()[EJobMetricName::TotalTimeOperationAborted] = totalTime;
                    metrics.Values()[EJobMetricName::MainResourceConsumptionOperationAborted] = mainResourceConsumption;
                    break;

                case EControllerState::Failed:
                    metrics.Values()[EJobMetricName::TotalTimeOperationFailed] = totalTime;
                    metrics.Values()[EJobMetricName::MainResourceConsumptionOperationFailed] = mainResourceConsumption;
                    break;

                default:
                    YT_ABORT();
            }
        }

        YT_TLOG_DEBUG("Adding total time per tree to residual job metrics on controller disposal")
            .With("FinalState", State_.load())
            .With("TotalTimePerTree", TotalTimePerTree_);
    }
}

void TOperationControllerBase::UpdateRuntimeParameters(const TOperationRuntimeParametersUpdatePtr& update)
{
    YT_VERIFY(!update->Acl || !update->AcoName);

    auto [isNonTrivialAcl, isAcoName] = AccessControlRule_.Read(
        [] (const auto& rule) {
            return std::make_pair(
                rule.IsAcl() && !rule.GetAcl().Entries.empty(),
                rule.IsAcoName());
        });

    // Should be checked by scheduler.
    // NB(coteeq): Trivial ACL is historically compatible with both new ACL and new AcoName.
    YT_VERIFY(!(update->Acl && isAcoName));
    YT_VERIFY(!(update->AcoName && isNonTrivialAcl));

    if (update->Acl) {
        AccessControlRule_.Exchange(TAccessControlRule(*update->Acl));
    }
    if (update->AcoName) {
        AccessControlRule_.Exchange(TAccessControlRule(*update->AcoName));
    }

    if (update->SchedulingTagFilter) {
        Spec_->SchedulingTagFilter = *update->SchedulingTagFilter;
        UpdateExecNodes();
    }
}

const TSpecManagerPtr& TOperationControllerBase::GetSpecManager() const
{
    return SpecManager_;
}

TOperationSpecBaseSealedConfigurator TOperationControllerBase::ConfigureUpdate()
{
    auto configurator = GetOperationSpecBaseConfigurator();
    configurator.Field("max_failed_job_count", &TOperationSpecBase::MaxFailedJobCount)
        .Updater(BIND_NO_PROPAGATE([&] (int newMaxFailedJobCount) {
            if (FailedJobCount_ >= newMaxFailedJobCount) {
                OnOperationFailed(GetMaxFailedJobCountReachedError(newMaxFailedJobCount));
            }
        }));

    return std::move(configurator).Seal();
}

void TOperationControllerBase::PatchSpec(INodePtr newCumulativeSpecPatch, bool dryRun)
{
    if (dryRun) {
        THROW_ERROR_EXCEPTION_UNLESS(
            State_.load() == EControllerState::Running,
            "Operation is not running");
        SpecManager_->ValidateSpecPatch(newCumulativeSpecPatch);
    } else {
        switch (State_) {
            case EControllerState::Preparing:
                YT_ABORT();
            case EControllerState::Running:
                // Ok.
                break;
            case EControllerState::Failing:
            case EControllerState::Completed:
            case EControllerState::Failed:
            case EControllerState::Aborted: {
                YT_TLOG_WARNING("Controller changed state before applying spec patch")
                    .With("ControllerState", State_.load());
                return;
            }
        }
        SpecManager_->ApplySpecPatch(std::move(newCumulativeSpecPatch));
    }
}

std::any TOperationControllerBase::CreateSafeAssertionGuard() const
{
    return NYT::CreateSafeAssertionGuard(
        Host_->GetCoreDumper(),
        Host_->GetCoreSemaphore(),
        CoreNotes_);
}

TOperationJobMetrics TOperationControllerBase::PullJobMetricsDelta(bool force)
{
    auto guard = Guard(JobMetricsDeltaPerTreeLock_);

    auto now = NProfiling::GetCpuInstant();
    auto reportPeriod = CachedJobMetricsReportPeriodCpuDuration_.load();
    if (!force && LastJobMetricsDeltaReportTime_ + DurationToCpuDuration(reportPeriod) > now) {
        return {};
    }

    TOperationJobMetrics result;
    for (auto& [treeId, delta] : JobMetricsDeltaPerTree_) {
        if (!delta.IsEmpty()) {
            result.push_back({treeId, delta});
            delta = TJobMetrics();
        }
    }
    LastJobMetricsDeltaReportTime_ = now;

    YT_TLOG_DEBUG_UNLESS(result.empty(), "Non-zero job metrics reported");

    return result;
}

TOperationAlertMap TOperationControllerBase::GetAlerts()
{
    auto guard = Guard(AlertsLock_);
    return Alerts_;
}

TOperationInfo TOperationControllerBase::BuildOperationInfo()
{
    // NB: BuildOperationInfo called by GetOperationInfo RPC method, that used scheduler at operation finalization.
    BuildAndSaveProgress();

    TOperationInfo result;

    result.Progress =
        BuildYsonStringFluently<EYsonType::MapFragment>()
            .Do(std::bind_front(&TOperationControllerBase::BuildProgress, this))
        .Finish();

    result.BriefProgress =
        BuildYsonStringFluently<EYsonType::MapFragment>()
            .Do(std::bind_front(&TOperationControllerBase::BuildBriefProgress, this))
        .Finish();

    result.Alerts =
        BuildYsonStringFluently<EYsonType::MapFragment>()
            .DoFor(GetAlerts(), [&] (TFluentMap fluent, const auto& pair) {
                const auto& [alertType, error] = pair;
                if (!error.IsOK()) {
                    fluent
                        .Item(FormatEnum(alertType)).Value(error);
                }
            })
        .Finish();

    result.RunningJobs =
        BuildYsonStringFluently<EYsonType::MapFragment>()
            .Do(std::bind_front(&TOperationControllerBase::BuildJobsYson, this))
        .Finish();

    result.MemoryUsage = GetMemoryUsage();

    result.ControllerState = State_;

    return result;
}

i64 TOperationControllerBase::GetMemoryUsage() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    const auto snapshot = GetGlobalMemoryUsageSnapshot();
    YT_VERIFY(snapshot);

    return snapshot->GetUsage(OperationIdTag, ToString(OperationId_));
}

bool TOperationControllerBase::HasEnoughChunkLists(
    bool isWritingStderrTable,
    bool isWritingCoreTable,
    bool isUsingJournalNbd)
{
    // We use this "result" variable to make sure that we have enough chunk lists
    // for every cell tag and start allocating them all in advance and simultaneously.
    bool result = true;
    for (auto [cellTag, count] : CellTagToRequiredOutputChunkListCount_) {
        if (count > 0 && !OutputChunkListPool_->HasEnough(cellTag, count)) {
            result = false;
        }
    }
    for (auto [cellTag, count] : CellTagToRequiredOutputHunkChunkListCount_) {
        if (count > 0 && !OutputHunkChunkListPool_->HasEnough(cellTag, count)) {
            result = false;
        }
    }
    for (auto [cellTag, count] : CellTagToRequiredDebugChunkListCount_) {
        if (StderrTable_ && !isWritingStderrTable && StderrTable_->ExternalCellTag == cellTag) {
            --count;
        }
        if (CoreTable_ && !isWritingCoreTable && CoreTable_->ExternalCellTag == cellTag) {
            --count;
        }
        YT_VERIFY(DebugChunkListPool_);
        if (count > 0 && !DebugChunkListPool_->HasEnough(cellTag, count)) {
            result = false;
        }
    }
    if (isUsingJournalNbd &&
        !JournalNbdChunkListPool_->HasEnough(CellTagFromId(JournalNbdTransaction_->GetId()), /*count*/ 1))
    {
        result = false;
    }
    return result;
}

TChunkListId TOperationControllerBase::ExtractOutputChunkList(TCellTag cellTag)
{
    return OutputChunkListPool_->Extract(cellTag);
}

TChunkListId TOperationControllerBase::ExtractOutputHunkChunkList(TCellTag cellTag)
{
    YT_VERIFY(OutputHunkChunkListPool_);
    return OutputHunkChunkListPool_->Extract(cellTag);
}

TChunkListId TOperationControllerBase::ExtractDebugChunkList(TCellTag cellTag)
{
    YT_VERIFY(DebugChunkListPool_);
    return DebugChunkListPool_->Extract(cellTag);
}

TChunkListId TOperationControllerBase::ExtractJournalNbdChunkList()
{
    YT_VERIFY(JournalNbdChunkListPool_ && JournalNbdTransaction_);
    return JournalNbdChunkListPool_->Extract(CellTagFromId(JournalNbdTransaction_->GetId()));
}

void TOperationControllerBase::ReleaseChunkTrees(
    const std::vector<TChunkListId>& chunkTreeIds,
    bool unstageRecursively,
    bool waitForSnapshot)
{
    if (waitForSnapshot) {
        YT_VERIFY(unstageRecursively);
        for (const auto& chunkTreeId : chunkTreeIds) {
            ChunkTreeReleaseQueue_.Push(chunkTreeId);
        }
    } else {
        Host_->AddChunkTreesToUnstageList(chunkTreeIds, unstageRecursively);
    }
}

void TOperationControllerBase::RegisterJoblet(const TJobletPtr& joblet)
{
    auto allocationId = AllocationIdFromJobId(joblet->JobId);

    auto& allocation = GetOrCrash(AllocationMap_, allocationId);
    YT_VERIFY(!allocation.Joblet);
    YT_VERIFY(joblet);

    allocation.Joblet = joblet;

    ++RunningJobCount_;
}

void TOperationControllerBase::UnregisterJoblet(const TJobletPtr& joblet)
{
    ReleaseMonitoringDescriptor(joblet);

    auto& allocation = GetOrCrash(AllocationMap_, AllocationIdFromJobId(joblet->JobId));
    YT_VERIFY(joblet == allocation.Joblet);
    allocation.Joblet.Reset();

    --RunningJobCount_;
}

TAllocation* TOperationControllerBase::FindAllocation(TAllocationId allocationId)
{
    auto allocationIt = AllocationMap_.find(allocationId);
    return allocationIt == end(AllocationMap_) ? nullptr : &allocationIt->second;
}

TJobletPtr TOperationControllerBase::FindJoblet(TAllocationId allocationId) const
{
    auto it = AllocationMap_.find(allocationId);
    return it == end(AllocationMap_) ? nullptr : it->second.Joblet;
}

TJobletPtr TOperationControllerBase::FindJoblet(TJobId jobId) const
{
    auto joblet = FindJoblet(AllocationIdFromJobId(jobId));
    if (joblet && joblet->JobId != jobId) {
        return nullptr;
    }

    return joblet;
}

TJobletPtr TOperationControllerBase::GetJoblet(TJobId jobId) const
{
    auto joblet = GetJoblet(AllocationIdFromJobId(jobId));

    YT_VERIFY(joblet->JobId == jobId);

    return joblet;
}

TJobletPtr TOperationControllerBase::GetJoblet(TAllocationId allocationId) const
{
    const auto& allocation = GetOrCrash(AllocationMap_, allocationId);
    YT_VERIFY(allocation.Joblet);

    return allocation.Joblet;
}

TJobletPtr TOperationControllerBase::GetJobletOrThrow(TJobId jobId) const
{
    auto joblet = FindJoblet(jobId);
    if (!joblet) {
        THROW_ERROR_EXCEPTION(
            NControllerAgent::EErrorCode::NoSuchJob,
            "No such job %v",
            jobId);
    }
    return joblet;
}

std::optional<TJobMonitoringDescriptor> TOperationControllerBase::AcquireMonitoringDescriptorForJob(
    const TJobletPtr& joblet,
    const TAllocation& /*allocation*/)
{
    YT_TLOG_DEBUG("Trying to assign monitoring descriptor to job")
        .With("JobId", joblet->JobId);

    auto descriptor = MonitoringDescriptorPool_.empty()
        ? RegisterNewMonitoringDescriptor(joblet)
        : TryAcquireMonitoringDescriptorFromPool(joblet);

    if (descriptor) {
        YT_TLOG_DEBUG("Monitoring descriptor assigned to job")
            .With("JobId", joblet->JobId)
            .With("MonitoringDescriptor", descriptor);

        ++MonitoredUserJobCount_;
    } else {
        YT_TLOG_DEBUG("Failed to assign monitoring descriptor to job")
            .With("JobId", joblet->JobId);
    }
    return descriptor;
}

std::optional<TJobMonitoringDescriptor> TOperationControllerBase::TryAcquireMonitoringDescriptorFromPool(const TJobletPtr& /*joblet*/)
{
    auto it = MonitoringDescriptorPool_.begin();
    // This is a temporary solution. Should be removed after the logic of MonitoringDescriptor and OperationController is separated
    while (it != MonitoringDescriptorPool_.end() && it->Guid == OperationId_.Underlying()) {
        ++it;
    }
    YT_VERIFY(it != MonitoringDescriptorPool_.end());
    auto foundDescriptor = *it;
    MonitoringDescriptorPool_.erase(it);
    return foundDescriptor;
}

std::optional<TJobMonitoringDescriptor> TOperationControllerBase::RegisterNewMonitoringDescriptor(const TJobletPtr& joblet)
{
    ++MonitoredUserJobAttemptCount_;
    if (MonitoredUserJobCount_ >= Config_->UserJobMonitoring->ExtendedMaxMonitoredUserJobsPerOperation) {
        SetOperationAlert(
            EOperationAlertType::UserJobMonitoringLimited,
            TError("Limit of monitored user jobs per operation reached, some jobs may be not monitored")
                .With("operation_type", OperationType_)
                .With("limit_per_operation", Config_->UserJobMonitoring->ExtendedMaxMonitoredUserJobsPerOperation));
        return {};
    }
    if (MonitoredUserJobCount_ >= Config_->UserJobMonitoring->DefaultMaxMonitoredUserJobsPerOperation &&
        !GetOrDefault(Config_->UserJobMonitoring->EnableExtendedMaxMonitoredUserJobsPerOperation, OperationType_))
    {
        // NB(omgronny): It's OK to reach default max monitored jobs, so we don't set alert here.
        YT_TLOG_DEBUG("Limit of monitored user jobs per operation reached")
            .With("OperationType", OperationType_)
            .With("LimitPerOperation", Config_->UserJobMonitoring->DefaultMaxMonitoredUserJobsPerOperation);
        return {};
    }


    if (auto descriptor = DoRegisterNewMonitoringDescriptor(joblet)) {
        ++RegisteredMonitoringDescriptorCount_;
        return descriptor;
    }
    return {};
}

std::optional<TJobMonitoringDescriptor> TOperationControllerBase::DoRegisterNewMonitoringDescriptor(const TJobletPtr& /*joblet*/)
{
    auto descriptor = Host_->TryAcquireJobMonitoringDescriptor(OperationId_);
    if (!descriptor) {
        SetOperationAlert(
            EOperationAlertType::UserJobMonitoringLimited,
            TError("Limit of monitored user jobs per controller agent reached, some jobs may be not monitored")
                .With("limit_per_controller_agent", Config_->UserJobMonitoring->MaxMonitoredUserJobsPerAgent));
        return {};
    }
    UsedMonitoringDescriptorCount_.Increment();
    return descriptor;
}

void TOperationControllerBase::ReleaseMonitoringDescriptor(const TJobletPtr& joblet)
{
    const auto& userJobSpec = joblet->Task->GetUserJobSpec();
    if (userJobSpec && userJobSpec->Monitoring->Enable) {
        --MonitoredUserJobAttemptCount_;
    }
    if (joblet->UserJobMonitoringDescriptor) {
        InsertOrCrash(MonitoringDescriptorPool_, *joblet->UserJobMonitoringDescriptor);
        --MonitoredUserJobCount_;
        // NB: We do not want to remove index, but old version of logic can be done with the following call.
        // Host->ReleaseJobMonitoringDescriptor(OperationId, joblet->UserJobMonitoringDescriptor->Index);
    }
    if (MonitoredUserJobCount_ <= MonitoredUserJobAttemptCount_) {
        SetOperationAlert(EOperationAlertType::UserJobMonitoringLimited, TError());
    }
}

int TOperationControllerBase::GetMonitoredUserJobCount() const
{
    return MonitoredUserJobCount_;
}

int TOperationControllerBase::GetRegisteredMonitoringDescriptorCount() const
{
    return RegisteredMonitoringDescriptorCount_;
}

std::vector<TAllocationId> TOperationControllerBase::GetAllocationIdsByTreeId(const std::string& treeId)
{
    std::vector<TAllocationId> allocationIds;
    allocationIds.reserve(size(AllocationMap_));
    for (const auto& [allocationId, allocation] : AllocationMap_) {
        if (allocation.Joblet && allocation.Joblet->TreeId == treeId) {
            allocationIds.push_back(allocationId);
        }
    }
    return allocationIds;
}

void TOperationControllerBase::SetProgressAttributesUpdated()
{
    ShouldUpdateProgressAttributesInCypress_ = false;
}

bool TOperationControllerBase::ShouldUpdateProgressAttributes() const
{
    return ShouldUpdateProgressAttributesInCypress_;
}

bool TOperationControllerBase::HasProgress() const
{
    if (!IsPrepared()) {
        return false;
    }

    {
        auto guard = Guard(ProgressLock_);
        return ProgressString_ && BriefProgressString_;
    }
}

void TOperationControllerBase::BuildPrepareAttributes(TFluentMap fluent) const
{
    YT_ASSERT_INVOKER_AFFINITY(InvokerPool_->GetInvoker(EOperationControllerQueue::Default));

    fluent
        .DoIf(static_cast<bool>(AutoMergeDirector_), [&] (TFluentMap fluent) {
            fluent
                .Item("auto_merge").BeginMap()
                    .Item("max_intermediate_chunk_count").Value(AutoMergeDirector_->GetMaxIntermediateChunkCount())
                    .Item("chunk_count_per_merge_job").Value(AutoMergeDirector_->GetChunkCountPerMergeJob())
                .EndMap();
        });
}

void TOperationControllerBase::BuildBriefSpec(TFluentMap fluent) const
{
    std::vector<TYPath> inputPaths;
    for (const auto& path : GetInputTablePaths()) {
        inputPaths.push_back(path.GetPath());
    }

    std::vector<TYPath> outputPaths;
    for (const auto& path : GetOutputTablePaths()) {
        outputPaths.push_back(path.GetPath());
    }

    fluent
        .OptionalItem("title", Spec_->Title)
        .OptionalItem("alias", Spec_->Alias)
        .Item("user_transaction_id").Value(UserTransactionId_)
        .Item("input_table_paths").ListLimited(inputPaths, 1)
        .Item("output_table_paths").ListLimited(outputPaths, 1);
}

void TOperationControllerBase::BuildProgress(TFluentMap fluent)
{
    if (!IsPrepared()) {
        return;
    }

    AccountExternalScheduleAllocationFailures();

    TAggregatedJobStatistics fullJobStatistics;
    try {
        fullJobStatistics = MergeJobStatistics(
            AggregatedFinishedJobStatistics_,
            AggregatedRunningJobStatistics_);
    } catch (const std::exception& ex) {
        SetOperationAlert(EOperationAlertType::IncompatibleStatistics, ex);
        // TODO(pavook): fail the operation after setting this alert.
    }

    fluent
        .Item("state").Value(State_.load())
        .Item("build_time").Value(TInstant::Now())
        .Item("ready_job_count").Value(GetPendingJobCount())
        .Item("job_statistics_v2").Value(fullJobStatistics)
        .Item("job_statistics").Do([this] (TFluentAny fluent) {
            AggregatedFinishedJobStatistics_.SerializeLegacy(fluent.GetConsumer());
        })
        .Item("peak_memory_usage").Value(PeakMemoryUsage_)
        .Item("estimated_input_statistics").BeginMap()
            .Do([&] (TFluentMap fluent) {
                Serialize(EstimatedInputStatistics_.value_or(TInputStatistics()), fluent);
            })
            .Item("unavailable_chunk_count").Value(GetUnavailableInputChunkCount() + UnavailableIntermediateChunkCount_)
            .Item("data_slice_count").Value(GetDataSliceCount())
        .EndMap()
        .Item("live_preview").BeginMap()
            .Item("output_supported").Value(IsLegacyOutputLivePreviewSupported())
            .Item("intermediate_supported").Value(IsLegacyIntermediateLivePreviewSupported())
            .Item("stderr_supported").Value(static_cast<bool>(StderrTable_))
            .Item("core_supported").Value(static_cast<bool>(CoreTable_))
            .Item("virtual_table_format").BeginMap()
                .Item("output_supported").Value(IsOutputLivePreviewSupported())
                .Item("intermediate_supported").Value(IsIntermediateLivePreviewSupported())
                .Item("stderr_supported").Value(static_cast<bool>(StderrTable_))
                .Item("core_supported").Value(static_cast<bool>(CoreTable_))
            .EndMap()
        .EndMap()
        .Item("schedule_job_statistics").BeginMap()
            .Item("count").Value(ScheduleAllocationStatistics_->GetCount())
            .Item("total_duration").Value(ScheduleAllocationStatistics_->GetTotalDuration())
            // COMPAT(eshcherbin)
            .Item("duration").Value(ScheduleAllocationStatistics_->GetTotalDuration())
            .Item("failed").Value(ScheduleAllocationStatistics_->Failed())
            .Item("successful_duration_estimate_us").Value(
                ScheduleAllocationStatistics_->SuccessfulDurationMovingAverage().GetAverage().value_or(TDuration::Zero()).MicroSeconds())
        .EndMap()
        // COMPAT(gritukan): Drop it in favour of "total_job_counter".
        .Item("jobs").Value(GetTotalJobCounter())
        .Item("total_job_counter").Value(GetTotalJobCounter())
        .Item("data_flow_graph").BeginMap()
            .Do(BIND(&TDataFlowGraph::BuildLegacyYson, DataFlowGraph_))
        .EndMap()
        // COMPAT(gritukan): Drop it in favour of per-task histograms.
        .DoIf(static_cast<bool>(EstimatedInputDataSizeHistogram_), [&] (TFluentMap fluent) {
            EstimatedInputDataSizeHistogram_->BuildHistogramView();
            fluent
                .Item("estimated_input_data_size_histogram").Value(*EstimatedInputDataSizeHistogram_);
        })
        .DoIf(static_cast<bool>(InputDataSizeHistogram_), [&] (TFluentMap fluent) {
            InputDataSizeHistogram_->BuildHistogramView();
            fluent
                .Item("input_data_size_histogram").Value(*InputDataSizeHistogram_);
        })
        .Item("snapshot_index").Value(SnapshotIndex_.load())
        .Item("recent_snapshot_index").Value(RecentSnapshotIndex_)
        .Item("last_successful_snapshot_time").Value(LastSuccessfulSnapshotTime_)
        .Item("tasks").DoListFor(GetTopologicallyOrderedTasks(), [=] (TFluentList fluent, const TTaskPtr& task) {
            fluent.Item()
                .BeginMap()
                    .Do(BIND(&TTask::BuildTaskYson, task))
                .EndMap();
        })
        .Item("data_flow").BeginList()
            .Do(BIND(&TDataFlowGraph::BuildDataFlowYson, DataFlowGraph_))
        .EndList();
}

void TOperationControllerBase::BuildBriefProgress(TFluentMap fluent) const
{
    if (IsPrepared()) {
        fluent
            .Item("state").Value(State_.load())
            // COMPAT(gritukan): Drop it in favour of "total_job_counter".
            .Item("jobs").Do(BIND([&] (TFluentAny fluent) {
                SerializeBriefVersion(GetTotalJobCounter(), fluent.GetConsumer());
            }))
            .Item("total_job_counter").Do(BIND([&] (TFluentAny fluent) {
                SerializeBriefVersion(GetTotalJobCounter(), fluent.GetConsumer());
            }))
            .Item("build_time").Value(TInstant::Now())
            .Item("registered_monitoring_descriptor_count").Value(GetRegisteredMonitoringDescriptorCount())
            .OptionalItem(
                "input_transaction_id",
                InputTransactions_
                    ? std::make_optional(InputTransactions_->GetLocalInputTransactionId())
                    : std::nullopt)
            .Item("output_transaction_id").Value(OutputTransaction_ ? OutputTransaction_->GetId() : NullTransactionId);
    }
}

void TOperationControllerBase::SafeBuildAndSaveProgress()
{
    YT_TLOG_DEBUG("Building and saving progress");

    auto progressString = BuildYsonStringFluently()
        .BeginMap()
        .Do([&] (TFluentMap fluent) {
            auto asyncResult = WaitFor(
                BIND(&TOperationControllerBase::BuildProgress, MakeStrong(this))
                    .AsyncVia(GetInvoker())
                    .Run(fluent));
                asyncResult
                    .ThrowOnError();
            })
        .EndMap();

    auto briefProgressString = BuildYsonStringFluently()
        .BeginMap()
            .Do([&] (TFluentMap fluent) {
                auto asyncResult = WaitFor(
                    BIND(&TOperationControllerBase::BuildBriefProgress, MakeStrong(this))
                        .AsyncVia(GetInvoker())
                        .Run(fluent));
                asyncResult
                    .ThrowOnError();
            })
        .EndMap();

    {
        auto guard = Guard(ProgressLock_);
        if (!ProgressString_ || ProgressString_ != progressString ||
            !BriefProgressString_ || BriefProgressString_ != briefProgressString)
        {
            ShouldUpdateProgressAttributesInCypress_ = true;
            YT_TLOG_DEBUG("New progress is different from previous one, should update progress");
        }
        ProgressString_ = progressString;
        BriefProgressString_ = briefProgressString;
    }
    YT_TLOG_DEBUG("Progress built and saved");
}

TYsonString TOperationControllerBase::GetProgress() const
{
    auto guard = Guard(ProgressLock_);
    return ProgressString_;
}

TYsonString TOperationControllerBase::GetBriefProgress() const
{
    auto guard = Guard(ProgressLock_);
    return BriefProgressString_;
}

IYPathServicePtr TOperationControllerBase::GetOrchid() const
{
    return Orchid_.Acquire();
}

void TOperationControllerBase::ZombifyOrchid()
{
    Orchid_.Store(BuildZombieOrchid());
}

const std::vector<NScheduler::TJobShellPtr>& TOperationControllerBase::GetJobShells() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return Spec_->JobShells;
}

NYson::TYsonString TOperationControllerBase::DoBuildJobsYson()
{
    return BuildYsonStringFluently<EYsonType::MapFragment>()
        .DoFor(AllocationMap_, [&] (TFluentMap fluent, const std::pair<const TAllocationId, TAllocation>& pair) {
            const auto& joblet = pair.second.Joblet;

            if (joblet && joblet->IsStarted()) {
                fluent.Item(ToString(joblet->JobId)).BeginMap()
                    .Do([&] (TFluentMap fluent) {
                        BuildJobAttributes(
                            joblet,
                            *joblet->JobState,
                            joblet->StderrSize,
                            fluent);
                    })
                .EndMap();
            }
        })
        .Finish();
}

void TOperationControllerBase::BuildJobsYson(TFluentMap fluent) const
{
    YT_ASSERT_INVOKER_AFFINITY(InvokerPool_->GetInvoker(EOperationControllerQueue::Default));
    fluent.GetConsumer()->OnRaw(CachedRunningJobs_.GetValue());
}

void TOperationControllerBase::BuildRetainedFinishedJobsYson(TFluentMap fluent) const
{
    for (const auto& [jobId, attributes] : RetainedFinishedJobs_) {
        fluent
            .Item(ToString(jobId)).Value(attributes);
    }
}

void TOperationControllerBase::EnrichJobInfo(NYTree::TFluentMap /*fluent*/, const TJobletPtr& /*joblet*/) const
{ }

void TOperationControllerBase::CheckTentativeTreeEligibility()
{
    THashSet<std::string> treeIds;
    for (const auto& task : Tasks_) {
        task->LogTentativeTreeStatistics();
        for (const auto& treeId : task->FindAndBanSlowTentativeTrees()) {
            treeIds.insert(treeId);
        }
    }
    for (const auto& treeId : treeIds) {
        MaybeBanInTentativeTree(treeId);
    }
}

TSharedRef TOperationControllerBase::SafeBuildJobSpecProto(
    const TJobletPtr& joblet,
    const std::optional<NScheduler::NProto::TScheduleAllocationSpec>& scheduleAllocationSpec)
{
    YT_ASSERT_INVOKER_AFFINITY(JobSpecBuildInvoker_);

    if (auto buildJobSpecProtoDelay = Spec_->TestingOperationOptions->BuildJobSpecProtoDelay) {
        Sleep(*buildJobSpecProtoDelay);
    }

    return joblet->Task->BuildJobSpecProto(joblet, scheduleAllocationSpec);
}

TJobStartInfo TOperationControllerBase::SafeSettleJob(TAllocationId allocationId, std::optional<TJobId> lastJobId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(EOperationControllerQueue::GetJobSpec));

    if (auto state = State_.load(); state != EControllerState::Running) {
        THROW_ERROR_EXCEPTION(
            NControllerAgent::EErrorCode::OperationIsNotRunning,
            "Operation controller is in %v state",
            state);
    }

    MaybeDelay(Spec_->TestingOperationOptions->SettleJobDelay, &Logger);

    if (Spec_->TestingOperationOptions->FailSettleJobRequests) {
        THROW_ERROR_EXCEPTION("Testing failure");
    }

    auto* maybeAllocation = FindAllocation(allocationId);
    if (!maybeAllocation) {
        YT_TLOG_DEBUG("Stale settle job request, no such allocation; send error instead of spec")
            .With("AllocationId", allocationId);
        THROW_ERROR_EXCEPTION(
            NScheduler::EErrorCode::NoSuchAllocation,
            "No such allocation %v",
            allocationId);
    }

    auto& allocation = *maybeAllocation;

    if (allocation.Joblet && lastJobId && IsJobIdEarlier(allocation.Joblet->JobId, *lastJobId)) {
        // TODO(pogorelov): Support multijob allocation revival.
        THROW_ERROR_EXCEPTION("Failed to settle new job (looks like allocation has been revived)");
    }

    {
        bool requestIsStale = !allocation.Joblet && !lastJobId;

        THROW_ERROR_EXCEPTION_IF(
            requestIsStale,
            "Settle job request looks like retry");
    }

    if (!allocation.Joblet) {
        if (allocation.NewJobsForbiddenReason) {
            THROW_ERROR_EXCEPTION(
                "Settling new job in allocation is forbidden")
                .With("reason", *allocation.NewJobsForbiddenReason);
        }

        YT_VERIFY(lastJobId);
        YT_VERIFY(allocation.LastJobInfo);
        auto failReason = TryScheduleNextJob(allocation, GetLaterJobId(allocation.LastJobInfo->JobId, *lastJobId));

        YT_ASSERT(failReason || allocation.Joblet);

        if (failReason) {
            THROW_ERROR_EXCEPTION(
                "Failed to schedule new job in allocation")
                .With("fail_reason", *failReason);
        }
    }

    // We hold strong ref to not accidentally use object, destroyed during context switch.
    auto joblet = allocation.Joblet;

    if (!joblet->JobSpecProtoFuture) {
        YT_TLOG_WARNING("Job spec future is missing")
            .With("AllocationId", allocationId)
            .With("JobId", joblet->JobId);
        THROW_ERROR_EXCEPTION("Job for allocation %v is missing (request looks stale)", allocationId);
    }

    auto specBlob = WaitFor(joblet->JobSpecProtoFuture)
        .ValueOrThrow();

    auto operationState = State_.load();
    if (operationState != EControllerState::Running) {
        YT_TLOG_DEBUG("Stale settle job request, operation is already not running; send error instead of spec")
            .With("AllocationId", allocationId)
            .With("OperationState", operationState);
        THROW_ERROR_EXCEPTION("Operation is not running");
    }

    //! NB(arkady-e1ppa): Concurrent OnJobAborted(Failed/Completed)
    //! can unregister joblet without changing the operation state yet.
    //! In such cases we might start job which was already finished.
    if (!FindJoblet(joblet->JobId)) {
        YT_TLOG_DEBUG("Stale settle job request, job is already finished; send error instead of spec")
            .With("AllocationId", allocationId);
        THROW_ERROR_EXCEPTION("Job is already finished");
    }

    YT_VERIFY(allocation.Joblet);

    OnJobStarted(allocation.Joblet);

    return TJobStartInfo{
        .JobId = allocation.Joblet->JobId,
        .JobSpecBlob = std::move(specBlob),
    };
}

TYsonString TOperationControllerBase::GetSuspiciousJobsYson() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = ReaderGuard(CachedSuspiciousJobsYsonLock_);
    return CachedSuspiciousJobsYson_;
}

void TOperationControllerBase::UpdateSuspiciousJobsYson()
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker());

    // We sort suspicious jobs by their last activity time and then
    // leave top `MaxOrchidEntryCountPerType` for each job type.

    std::vector<TJobletPtr> suspiciousJoblets;
    for (const auto& [_, allocation] : AllocationMap_) {
        if (allocation.Joblet && allocation.Joblet->Suspicious) {
            suspiciousJoblets.push_back(allocation.Joblet);
        }
    }

    std::ranges::sort(suspiciousJoblets, {}, &TJoblet::LastActivityTime);

    THashMap<EJobType, int> suspiciousJobCountPerType;

    auto yson = BuildYsonStringFluently<EYsonType::MapFragment>()
        .DoFor(
            suspiciousJoblets,
            [&] (TFluentMap fluent, const TJobletPtr& joblet) {
                auto& count = suspiciousJobCountPerType[joblet->JobType];
                if (count < Config_->SuspiciousJobs->MaxOrchidEntryCountPerType) {
                    ++count;
                    fluent.Item(ToString(joblet->JobId))
                        .BeginMap()
                            .Item("operation_id").Value(ToString(OperationId_))
                            .Item("type").Value(joblet->JobType)
                            .Item("brief_statistics").Value(joblet->BriefStatistics)
                            .Item("node").Value(NNodeTrackerClient::GetDefaultAddress(joblet->NodeDescriptor.Addresses))
                            .Item("last_activity_time").Value(joblet->LastActivityTime)
                        .EndMap();
                }
            })
        .Finish();

    {
        auto guard = WriterGuard(CachedSuspiciousJobsYsonLock_);
        CachedSuspiciousJobsYson_ = std::move(yson);
    }
}

void TOperationControllerBase::UpdateAggregatedRunningJobStatistics()
{
    auto statisticsLimit = Options_->CustomStatisticsCountLimit;

    YT_TLOG_DEBUG("Updating aggregated running job statistics")
        .With("StatisticsLimit", statisticsLimit)
        .With("RunningJobCount", RunningJobCount_);

    // A lightweight structure that represents a snapshot of a joblet that is safe to be used
    // in a separate invoker. Note that job statistics and controller statistics are const-qualified,
    // thus they are immutable.
    struct TJobletSnapshot
    {
        std::shared_ptr<const TStatistics> JobStatistics;
        std::shared_ptr<const TStatistics> ControllerStatistics;
        TJobStatisticsTags Tags;
    };

    std::vector<TJobletSnapshot> snapshots;
    snapshots.reserve(AllocationMap_.size());
    for (const auto& [allocationId, allocation] : AllocationMap_) {
        if (allocation.Joblet) {
            snapshots.emplace_back(TJobletSnapshot{
                .JobStatistics = allocation.Joblet->JobStatistics,
                .ControllerStatistics = allocation.Joblet->ControllerStatistics,
                .Tags = allocation.Joblet->GetAggregationTags(EJobState::Running),
            });
        }
    }

    // NB: This routine will be done in a separate thread pool.
    auto buildAggregatedStatisticsHeavy = [this, snapshots = std::move(snapshots), statisticsLimit, Logger = this->Logger] {
        TAggregatedJobStatistics runningJobStatistics;
        bool isLimitExceeded = false;

        YT_TLOG_DEBUG("Starting aggregated job statistics update heavy routine");

        static const auto AggregationYieldPeriod = TDuration::MilliSeconds(10);

        auto yielder = CreatePeriodicYielder(AggregationYieldPeriod);

        for (const auto& [jobStatistics, controllerStatistics, tags] : snapshots) {
            SafeUpdateAggregatedJobStatistics(
                this,
                runningJobStatistics,
                tags,
                *jobStatistics,
                *controllerStatistics,
                statisticsLimit,
                &isLimitExceeded);
            yielder.TryYield();
        }

        YT_TLOG_DEBUG("Aggregated job statistics update heavy routine finished");

        return std::pair(std::move(runningJobStatistics), isLimitExceeded);
    };

    YT_TLOG_DEBUG("Scheduling aggregated job statistics update heavy routine");

    NProfiling::TWallTimer wallTimer;
    auto [runningJobStatistics, isLimitExceeded] = WaitFor(
        BIND(buildAggregatedStatisticsHeavy)
            .AsyncVia(Host_->GetStatisticsOffloadInvoker())
            .Run())
        .Value();

    YT_TLOG_DEBUG("New aggregated job statistics are ready")
        .With("HeavyWallTime", wallTimer.GetElapsedTime());

    if (isLimitExceeded) {
        SetOperationAlert(EOperationAlertType::CustomStatisticsLimitExceeded,
            TError("Limit for number of custom statistics exceeded for operation, so they are truncated")
                .With("limit", statisticsLimit));
    }

    // Old aggregated statistics will be destroyed in controller invoker but I am too lazy to fix that now.
    AggregatedRunningJobStatistics_ = std::move(runningJobStatistics);
}

void TOperationControllerBase::ReleaseJobs(const std::vector<TJobId>& jobIds)
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(CancelableInvokerPool_);

    YT_TLOG_DEBUG("Releasing jobs")
        .With("JobCount", std::size(jobIds));

    if (std::empty(jobIds)) {
        return;
    }

    std::vector<TJobToRelease> jobsToRelease;
    jobsToRelease.reserve(jobIds.size());
    for (auto jobId : jobIds) {
        if (auto it = JobIdToReleaseFlags_.find(jobId); it != JobIdToReleaseFlags_.end()) {
            jobsToRelease.emplace_back(TJobToRelease{jobId, it->second});
            JobIdToReleaseFlags_.erase(it);
        }
    }

    Host_->ReleaseJobs(std::move(jobsToRelease));
}

// TODO(max42): rename job -> joblet.
void TOperationControllerBase::AnalyzeBriefStatistics(
    const TJobletPtr& joblet,
    const TSuspiciousJobsOptionsPtr& options,
    const TErrorOr<TBriefJobStatisticsPtr>& briefStatisticsOrError)
{
    if (!briefStatisticsOrError.IsOK()) {
        if (joblet->BriefStatistics) {
            // Failures in brief statistics building are normal during job startup,
            // when readers and writers are not built yet. After we successfully built
            // brief statistics once, we shouldn't fail anymore.

            YT_TLOG_WARNING("Failed to build brief job statistics")
                .With("JobId", joblet->JobId)
                .With(briefStatisticsOrError);
        }

        return;
    }

    const auto& briefStatistics = briefStatisticsOrError.Value();

    bool wasActive = !joblet->BriefStatistics ||
        CheckJobActivity(
            joblet->BriefStatistics,
            briefStatistics,
            options,
            joblet->JobType);
    bool shouldIgnore = joblet->ResourceLimits.GetCpu() < options->MinRequiredCpuLimit;

    bool wasSuspicious = joblet->Suspicious;
    joblet->Suspicious = !wasActive &&
        (briefStatistics->Timestamp - joblet->LastActivityTime > options->InactivityTimeout) &&
        !shouldIgnore;
    if (!wasSuspicious && joblet->Suspicious) {
        YT_TLOG_DEBUG("Found a suspicious job")
            .With("JobId", joblet->JobId)
            .With("JobType", joblet->JobType)
            .With("LastActivityTime", joblet->LastActivityTime)
            .With("SuspiciousInactivityTimeout", options->InactivityTimeout)
            .With("OldBriefStatistics", joblet->BriefStatistics)
            .With("NewBriefStatistics", briefStatistics);
    }

    joblet->BriefStatistics = briefStatistics;

    if (wasActive) {
        joblet->LastActivityTime = joblet->BriefStatistics->Timestamp;
    }
}

void TOperationControllerBase::UpdateAggregatedFinishedJobStatistics(const TJobletPtr& joblet, const TJobSummary& jobSummary)
{
    i64 statisticsLimit = Options_->CustomStatisticsCountLimit;
    bool isLimitExceeded = false;

    SafeUpdateAggregatedJobStatistics(
        this,
        AggregatedFinishedJobStatistics_,
        joblet->GetAggregationTags(jobSummary.State),
        *joblet->JobStatistics,
        *joblet->ControllerStatistics,
        statisticsLimit,
        &isLimitExceeded);

    if (isLimitExceeded) {
        SetOperationAlert(EOperationAlertType::CustomStatisticsLimitExceeded,
            TError("Limit for number of custom statistics exceeded for operation, so they are truncated")
                .With("limit", statisticsLimit));
    }

    joblet->Task->UpdateAggregatedFinishedJobStatistics(joblet, jobSummary);
}

void TOperationControllerBase::UpdateHighThreadCountJob(
    const TJobletPtr& joblet,
    const TJobSummary& jobSummary)
{
    if (!jobSummary.Statistics) {
        return;
    }

    if (Config_->MaxJobThreadCountFormula.IsEmpty()) {
        return;
    }

    auto threadCount = FindNumericValue(*jobSummary.Statistics, "/user_job/cpu/peak_thread_count"_SP);
    if (!threadCount) {
        return;
    }

    const auto& taskName = joblet->Task->GetVertexDescriptor();

    // Already have a violating job for this task.
    if (HighThreadCountJobPerTask_.contains(taskName)) {
        return;
    }

    const auto& userJobSpec = joblet->Task->GetUserJobSpec();
    if (!userJobSpec) {
        return;
    }

    const auto cpuLimit = static_cast<i64>(std::ceil(userJobSpec->CpuLimit));
    i64 threadLimit = 0;
    try {
        threadLimit = Config_->MaxJobThreadCountFormula.Eval({{"cpu", cpuLimit}});
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Failed to evaluate max_job_thread_count_formula")
            .With("TaskName", taskName)
            .With(ex);
        return;
    }

    if (*threadCount > threadLimit) {
        HighThreadCountJobPerTask_[taskName] = THighThreadCountJobInfo{
            .JobId = jobSummary.Id,
            .ThreadCount = *threadCount,
            .Threshold = threadLimit,
        };
    }
}

void TOperationControllerBase::UpdateJobMetrics(const TJobletPtr& joblet, const TJobSummary& jobSummary, bool isJobFinished)
{
    YT_TLOG_TRACE("Updating job metrics")
        .With("JobId", joblet->JobId);

    auto delta = joblet->UpdateJobMetrics(jobSummary, isJobFinished);
    {
        auto guard = Guard(JobMetricsDeltaPerTreeLock_);

        auto it = JobMetricsDeltaPerTree_.find(joblet->TreeId);
        if (it == JobMetricsDeltaPerTree_.end()) {
            YT_VERIFY(JobMetricsDeltaPerTree_.emplace(joblet->TreeId, delta).second);
        } else {
            it->second += delta;
        }

        TotalTimePerTree_[joblet->TreeId] += delta.Values()[EJobMetricName::TotalTime];
        MainResourceConsumptionPerTree_[joblet->TreeId] += delta.Values()[EJobMetricName::TotalTime] *
            GetResource(joblet->ResourceLimits, PoolTreeControllerSettingsMap_[joblet->TreeId].MainResource);
    }
}

void TOperationControllerBase::LogProgress(bool force)
{
    if (!HasProgress()) {
        return;
    }

    auto now = GetCpuInstant();
    if (force || now > NextLogProgressDeadline_) {
        NextLogProgressDeadline_ = now + LogProgressBackoff_;
        YT_TLOG_DEBUG("Operation progress")
            .With("Progress", GetLoggingProgress());
    }
}

ui64 TOperationControllerBase::NextJobIndex()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return JobIndexGenerator_.Next();
}

TOperationId TOperationControllerBase::GetOperationId() const
{
    return OperationId_;
}

EOperationType TOperationControllerBase::GetOperationType() const
{
    return OperationType_;
}

TInstant TOperationControllerBase::GetStartTime() const
{
    return StartTime_;
}

const std::string& TOperationControllerBase::GetAuthenticatedUser() const
{
    return AuthenticatedUser_;
}

const TChunkListPoolPtr& TOperationControllerBase::GetOutputChunkListPool() const
{
    return OutputChunkListPool_;
}

const TChunkListPoolPtr& TOperationControllerBase::GetOutputHunkChunkListPool() const
{
    YT_VERIFY(OutputHunkChunkListPool_);
    return OutputHunkChunkListPool_;
}

const TControllerAgentConfigPtr& TOperationControllerBase::GetConfig() const
{
    return Config_;
}

const TOperationSpecBasePtr& TOperationControllerBase::GetSpec() const
{
    return Spec_;
}

const TOperationOptionsPtr& TOperationControllerBase::GetOptions() const
{
    return Options_;
}

const TOutputTablePtr& TOperationControllerBase::StderrTable() const
{
    return StderrTable_;
}

const TOutputTablePtr& TOperationControllerBase::CoreTable() const
{
    return CoreTable_;
}

const std::optional<TJobResources>& TOperationControllerBase::CachedMaxAvailableExecNodeResources() const
{
    return CachedMaxAvailableExecNodeResources_;
}

TInputManagerPtr TOperationControllerBase::GetInputManager() const
{
    return InputManager_;
}

bool TOperationControllerBase::IsRowCountPreserved() const
{
    return false;
}

i64 TOperationControllerBase::GetUnavailableInputChunkCount() const
{
    if (!DataSliceFetcherChunkScrapers_.empty() && State_ == EControllerState::Preparing) {
        i64 result = 0;
        for (const auto& fetcher : DataSliceFetcherChunkScrapers_) {
            result += fetcher->GetUnavailableChunkCount();
        }
        return result;
    }
    return InputManager_->GetUnavailableInputChunkCount();
}

int TOperationControllerBase::GetTotalJobCount() const
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(CancelableInvokerPool_);

    // Avoid accessing the state while not prepared.
    if (!IsPrepared()) {
        return 0;
    }

    return GetTotalJobCounter()->GetTotal();
}

i64 TOperationControllerBase::GetDataSliceCount() const
{
    i64 result = 0;
    for (const auto& task : Tasks_) {
        result += task->GetInputDataSliceCount();
    }

    return result;
}

double TOperationControllerBase::GetCpuLimit(const TUserJobSpecPtr& userJobSpec) const
{
    return std::max(userJobSpec->CpuLimit, Options_->MinCpuLimit);
}

void TOperationControllerBase::InitUserJobSpecTemplate(
    NControllerAgent::NProto::TUserJobSpec* jobSpec,
    const TUserJobSpecPtr& jobSpecConfig,
    const std::vector<TUserFile>& files,
    const std::string& debugArtifactsAccount)
{
    const auto& userJobOptions = Options_->UserJob;

    jobSpec->set_shell_command(jobSpecConfig->Command);
    if (jobSpecConfig->JobTimeLimit) {
        jobSpec->set_job_time_limit(ToProto(*jobSpecConfig->JobTimeLimit));
    }
    jobSpec->set_prepare_time_limit(ToProto(jobSpecConfig->PrepareTimeLimit));
    jobSpec->set_memory_limit(jobSpecConfig->MemoryLimit + Config_->ExecFootprintMemory.value_or(0L));
    jobSpec->set_include_memory_mapped_files(jobSpecConfig->IncludeMemoryMappedFiles);
    jobSpec->set_use_yamr_descriptors(jobSpecConfig->UseYamrDescriptors);
    jobSpec->set_check_input_fully_consumed(jobSpecConfig->CheckInputFullyConsumed);
    jobSpec->set_max_stderr_size(jobSpecConfig->MaxStderrSize);
    jobSpec->set_custom_statistics_count_limit(jobSpecConfig->CustomStatisticsCountLimit);
    jobSpec->set_debug_artifacts_account(debugArtifactsAccount);
    jobSpec->set_set_container_cpu_limit(jobSpecConfig->SetContainerCpuLimit || Options_->SetContainerCpuLimit);
    jobSpec->set_redirect_stdout_to_stderr(jobSpecConfig->RedirectStdoutToStderr);
    jobSpec->set_enable_debug_command_line_arguments(jobSpecConfig->EnableDebugCommandLineArguments);
    jobSpec->set_close_stdout_if_unused(jobSpecConfig->CloseStdoutIfUnused);

    auto specifiedCpuLimit = GetCpuLimit(jobSpecConfig);
    // This is common policy for all operations of given type.
    if (Options_->SetContainerCpuLimit) {
        double cpuLimit = [&] {
            switch (Options_->CpuLimitOvercommitMode) {
                case ECpuLimitOvercommitMode::Linear:
                    return Options_->CpuLimitOvercommitMultiplier * specifiedCpuLimit +
                        Options_->InitialCpuLimitOvercommit;
                case ECpuLimitOvercommitMode::Minimum:
                    return std::min(
                        specifiedCpuLimit * Options_->CpuLimitOvercommitMultiplier,
                        specifiedCpuLimit + Options_->InitialCpuLimitOvercommit);
                default:
                    YT_ABORT();
            }
        }();
        jobSpec->set_container_cpu_limit(cpuLimit);
    }

    i64 threadLimit = 0;
    try {
        threadLimit = userJobOptions->ThreadLimitFormula.Eval({{"cpu", static_cast<i64>(std::ceil(specifiedCpuLimit))}});
    } catch (const std::exception& ex) {
        THROW_ERROR_EXCEPTION("Failed to evaluate %Qv", "thread_limit_formula").With(ex);
    }
    jobSpec->set_thread_limit(threadLimit);

    // Option in task spec overrides value in operation options.
    if (jobSpecConfig->SetContainerCpuLimit) {
        jobSpec->set_container_cpu_limit(specifiedCpuLimit);
    }

    jobSpec->set_force_core_dump(jobSpecConfig->ForceCoreDump);

    jobSpec->set_port_count(jobSpecConfig->PortCount);
    jobSpec->set_use_porto_memory_tracking(jobSpecConfig->UsePortoMemoryTracking);

    // COMPAT(krasovav)
    std::vector<TTmpfsVolumeConfigPtr> requestedTmpfsVolumeConfigs;
    requestedTmpfsVolumeConfigs.resize(jobSpecConfig->Volumes.size());
    int maxTmpfsIndex = -1;
    for (const auto& volumeMount : jobSpecConfig->JobVolumeMounts) {
        const auto& tmpfsVolume = jobSpecConfig->Volumes[volumeMount->VolumeId];

        if (!tmpfsVolume->DiskRequest) {
            continue;
        }

        auto tmpfsDiskRequest = tmpfsVolume->DiskRequest->TryGetConcrete<TTmpfsStorageRequest>();
        if (!tmpfsDiskRequest) {
            continue;
        }

        auto volume = New<TTmpfsVolumeConfig>();
        volume->Path = volumeMount->MountPath.string();
        volume->Size = tmpfsDiskRequest->DiskSpace;

        YT_VERIFY(tmpfsDiskRequest->TmpfsIndex);
        maxTmpfsIndex = std::max(maxTmpfsIndex, *tmpfsDiskRequest->TmpfsIndex);
        requestedTmpfsVolumeConfigs[*tmpfsDiskRequest->TmpfsIndex] = std::move(volume);
    }
    requestedTmpfsVolumeConfigs.resize(maxTmpfsIndex + 1);


    for (const auto& tmpfsDiskRequest : requestedTmpfsVolumeConfigs) {
        if (!tmpfsDiskRequest) {
            break;
        }
        BuildTmpfsVolumeSpec(jobSpec->add_tmpfs_volumes(), *tmpfsDiskRequest);
    }

    {
        THashMap<TStringBuf, const TUserFile*> layerPathToUserFile;
        for (const auto& file : files) {
            if (file.Layer) {
                layerPathToUserFile[file.GetPath()] = &file;
            }
        }
        for (const auto& volumeMount : jobSpecConfig->JobVolumeMounts) {
            ToProto(jobSpec->add_job_volume_mounts(), *volumeMount);
        }

        auto* protoVolumes = jobSpec->mutable_volumes();
        const auto& journalNbdSpecs = GetJournalNbdSpecs(jobSpecConfig);
        for (const auto& [name, volume]: jobSpecConfig->Volumes) {
            auto& protoVolume = (*protoVolumes)[name];
            auto it = journalNbdSpecs.find(name);
            BuildVolumeSpec(
                &protoVolume,
                *volume,
                layerPathToUserFile,
                it == journalNbdSpecs.end() ? nullptr : &it->second);
        }

        // COMPAT(krasovav)
        std::optional<TStringBuf> rootVolumeId;
        for (const auto& volumeMount : jobSpecConfig->JobVolumeMounts) {
            if (volumeMount->MountPath == "/") {
                rootVolumeId = volumeMount->VolumeId;
                break;
            }
        }

        if (rootVolumeId) {
            *jobSpec->mutable_root_volume_layers() = jobSpec->volumes().at(*rootVolumeId).layers();
        }
    }

    if (jobSpecConfig->InterruptionSignal) {
        jobSpec->set_interruption_signal(*jobSpecConfig->InterruptionSignal);
        jobSpec->set_signal_root_process_only(jobSpecConfig->SignalRootProcessOnly);
    }

    if (Config_->IopsThreshold) {
        jobSpec->set_iops_threshold(*Config_->IopsThreshold);
        if (Config_->IopsThrottlerLimit) {
            jobSpec->set_iops_throttler_limit(*Config_->IopsThrottlerLimit);
        }
    }

    {
        // Set input and output format.
        TFormat inputFormat(EFormatType::Yson);
        TFormat outputFormat(EFormatType::Yson);

        if (jobSpecConfig->Format) {
            inputFormat = outputFormat = *jobSpecConfig->Format;
        }

        if (jobSpecConfig->InputFormat) {
            inputFormat = *jobSpecConfig->InputFormat;
        }

        if (jobSpecConfig->OutputFormat) {
            outputFormat = *jobSpecConfig->OutputFormat;
        }

        jobSpec->set_input_format(ToProto(ConvertToYsonString(inputFormat)));
        jobSpec->set_output_format(ToProto(ConvertToYsonString(outputFormat)));
    }

    jobSpec->set_enable_gpu_layers(jobSpecConfig->EnableGpuLayers);

    if (jobSpecConfig->CudaToolkitVersion) {
        jobSpec->set_cuda_toolkit_version(*jobSpecConfig->CudaToolkitVersion);
    }

    if (jobSpecConfig->EnableGpuCheck && jobSpecConfig->GpuLimit > 0) {
        const auto& options = Options_->GpuCheck;
        jobSpec->set_gpu_check_binary_path(options->BinaryPath);
        ToProto(jobSpec->mutable_gpu_check_binary_args(), options->BinaryArgs);
        if (options->NetworkProject) {
            auto networkProject = GetNetworkProject(Host_->GetClient(), AuthenticatedUser_, *(options->NetworkProject));
            ToProto(jobSpec->mutable_gpu_check_network_project(), networkProject);
        }

        auto* protoEnvironment = jobSpec->mutable_gpu_check_environment();
        (*protoEnvironment)["YT_OPERATION_ID"] = ToString(OperationId_);
    }

    if (jobSpecConfig->NetworkProject) {
        auto networkProject = GetNetworkProject(Host_->GetClient(), AuthenticatedUser_, *jobSpecConfig->NetworkProject);
        ToProto(jobSpec->mutable_network_project(), networkProject);
    }

    jobSpec->set_enable_porto(ToProto(jobSpecConfig->EnablePorto.value_or(Config_->DefaultEnablePorto)));
    jobSpec->set_fail_job_on_core_dump(jobSpecConfig->FailJobOnCoreDump);
    jobSpec->set_enable_cuda_gpu_core_dump(GetEnableCudaGpuCoreDump());

    jobSpec->set_enable_fuse(jobSpecConfig->EnableFuse);

    jobSpec->set_use_smaps_memory_tracker(jobSpecConfig->UseSMapsMemoryTracker);

    auto fillEnvironment = [&] (const auto& env) {
        for (const auto& [key, value] : env) {
            jobSpec->add_environment(Format("%v=%v", key, value));
        }
    };

    // Image environment is passed through a separate channel: the job proxy
    // applies it verbatim, without $(...)-pattern substitution.
    for (const auto& [key, value] : jobSpecConfig->DockerImageEnvironment) {
        jobSpec->add_docker_image_environment(Format("%v=%v", key, value));
    }

    // Global environment.
    fillEnvironment(Config_->Environment);

    // Local environment.
    fillEnvironment(jobSpecConfig->Environment);

    BuildFileSpecs(jobSpec, files, jobSpecConfig, Config_->EnableBypassArtifactCache);

    if (jobSpecConfig->Monitoring->Enable) {
        ToProto(jobSpec->mutable_monitoring_config()->mutable_sensor_names(), jobSpecConfig->Monitoring->SensorNames);
        jobSpec->mutable_monitoring_config()->set_request_gpu_monitoring(jobSpecConfig->Monitoring->RequestGpuMonitoring);
    }

    if (Config_->EnableJobArchiveTtl && jobSpecConfig->ArchiveTtl) {
        jobSpec->set_archive_ttl(ToProto(*jobSpecConfig->ArchiveTtl));
    }

    jobSpec->set_enable_rpc_proxy_in_job_proxy(jobSpecConfig->EnableRpcProxyInJobProxy);
    jobSpec->set_enable_shuffle_service_in_job_proxy(jobSpecConfig->EnableShuffleServiceInJobProxy);
    jobSpec->set_rpc_proxy_worker_thread_pool_size(jobSpecConfig->RpcProxyWorkerThreadPoolSize);

    jobSpec->set_start_queue_consumer_registration_manager(jobSpecConfig->StartQueueConsumerRegistrationManager);

    // COMPAT(krasovav)
    jobSpec->set_enable_caching_artifacts_phase(true);

    auto normalizeDockerImage = [this] (const std::string& dockerImage, bool& needDockerAuth) {
        std::optional<std::string> normalizedImage;

        TDockerImageSpec dockerImageSpec(dockerImage, Config_->DockerRegistry);
        if (!dockerImageSpec.IsInternal || Config_->DockerRegistry->ForwardInternalImagesToJobSpecs) {
            normalizedImage = dockerImageSpec.GetDockerImage();
        }

        needDockerAuth |= dockerImageSpec.IsInternal && Config_->DockerRegistry->UseYtTokenForInternalRegistry;
        return normalizedImage;
    };

    // Pass normalized docker image reference into job spec.
    auto needDockerAuth = false;
    if (jobSpecConfig->DockerImage) {
        auto normalizedImageOpt = normalizeDockerImage(*jobSpecConfig->DockerImage, needDockerAuth);
        if (normalizedImageOpt) {
            jobSpec->set_docker_image(*normalizedImageOpt);
        }
    }

    jobSpec->set_enable_fixed_user_id(jobSpecConfig->EnableFixedUserId);

    auto* protoSidecars = jobSpec->mutable_sidecars();
    for (const auto& [sidecarName, sidecarSpec]: jobSpecConfig->Sidecars) {
        auto& protoSidecar = (*protoSidecars)[sidecarName];
        ToProto(&protoSidecar, *sidecarSpec);

        if (sidecarSpec->DockerImage) {
            auto normalizedImageOpt = normalizeDockerImage(*sidecarSpec->DockerImage, needDockerAuth);
            if (normalizedImageOpt) {
                protoSidecar.set_docker_image(*normalizedImageOpt);
            } else {
                // ToProto(..) sets the docker_image as-is, but we want either the normalized one,
                // or no image at all (same as with the main job), so we clear it in this case.
                protoSidecar.clear_docker_image();
            }
        }

        for (const auto& volumeMount : sidecarSpec->SidecarVolumeMounts) {
            ToProto(protoSidecar.add_sidecar_volume_mounts(), *volumeMount);
        }
    }

    AddSharedJobEnvironmentVariable(jobSpec, "YT_OPERATION_ID", ToString(OperationId_));

    if (jobSpecConfig->ExtraEnvironment.contains(EExtraEnvironment::DiscoveryServerAddresses)) {
        auto addresses = ConvertToYsonString(Client_->GetNativeConnection()->GetDiscoveryServerAddresses(), EYsonFormat::Text);
        AddSharedJobEnvironmentVariable(jobSpec, "YT_DISCOVERY_ADDRESSES", addresses.AsStringBuf());
    }

    if (jobSpecConfig->DockerImage) {
        AddSharedJobEnvironmentVariable(jobSpec, "YT_JOB_DOCKER_IMAGE", *jobSpecConfig->DockerImage);
    }

    // If any of the Docker images from the main job or from the sidecars requires Docker auth,
    // generate it now.
    if (needDockerAuth) {
        GenerateDockerAuthFromToken(SecureVault_, AuthenticatedUser_, jobSpec);
    }

    jobSpec->set_restrict_porto_place(jobSpecConfig->RestrictPortoPlace);
}

const std::vector<TUserFile>& TOperationControllerBase::GetUserFiles(const TUserJobSpecPtr& userJobSpec) const
{
    return GetOrCrash(UserJobFiles_, userJobSpec);
}

const THashMap<std::string, TJournalNbdSpec>& TOperationControllerBase::GetJournalNbdSpecs(
    const TUserJobSpecPtr& userJobSpec) const
{
    return GetOrCrash(JournalNbdSpecs_, userJobSpec);
}

void TOperationControllerBase::InitUserJobSpec(
    NControllerAgent::NProto::TUserJobSpec* jobSpec,
    const TJobletPtr& joblet) const
{
    YT_ASSERT_INVOKER_AFFINITY(JobSpecBuildInvoker_);

    ToProto(
        jobSpec->mutable_debug_transaction_id(),
        DebugTransaction_ ? DebugTransaction_->GetId() : NullTransactionId);

    ToProto(
        jobSpec->mutable_input_transaction_id(),
        InputTransactions_->GetLocalInputTransactionId());

    for (auto& [_, protoVolume] : *jobSpec->mutable_volumes()) {
        if (!protoVolume.has_nbd_disk_request()) {
            continue;
        }

        auto* protoNbdDiskRequest = protoVolume.mutable_nbd_disk_request();
        if (!protoNbdDiskRequest->has_journal_nbd()) {
            continue;
        }

        auto* protoJournalNbd = protoNbdDiskRequest->mutable_journal_nbd();
        ToProto(protoJournalNbd->mutable_transaction_id(), JournalNbdTransaction_->GetId());
        ToProto(protoJournalNbd->mutable_chunk_list_id(), joblet->JournalNbdChunkListId);
    }

    jobSpec->set_memory_reserve(joblet->UserJobMemoryReserve);
    jobSpec->set_enable_adaptive_tmpfs_memory_reserve(Spec_->EnableAdaptiveTmpfsMemoryReserve);
    jobSpec->set_job_proxy_memory_reserve(
        joblet->EstimatedResourceUsage.GetFootprintMemory() +
        joblet->EstimatedResourceUsage.GetJobProxyMemory() * joblet->JobProxyMemoryReserveFactor.value());

    if (Options_->SetSlotContainerMemoryLimit) {
        jobSpec->set_slot_container_memory_limit(
            jobSpec->memory_limit() +
            joblet->EstimatedResourceUsage.GetJobProxyMemory() +
            joblet->EstimatedResourceUsage.GetFootprintMemory() +
            Options_->SlotContainerMemoryOverhead);
    }

    // COMPAT(krasovav): Older snapshots only store the template environment on the main job.
    if (!jobSpec->sidecars().empty()) {
        RestoreSidecarTemplateEnvironments(jobSpec, *joblet->Task->GetUserJobSpec());
    }

    auto fillEnvironment = [&] (const auto& setEnvironmentVariable) {
        setEnvironmentVariable("YT_JOB_INDEX", ToString(joblet->JobIndex));
        setEnvironmentVariable("YT_TASK_JOB_INDEX", ToString(joblet->TaskJobIndex));
        setEnvironmentVariable("YT_JOB_ID", ToString(joblet->JobId));
        setEnvironmentVariable("YT_JOB_COOKIE", ToString(joblet->OutputCookie));
        setEnvironmentVariable("YT_COLLECTIVE_MEMBER_RANK", ToString(joblet->CollectiveInfo.Rank));
        setEnvironmentVariable("YT_COLLECTIVE_ID", ToString(joblet->CollectiveInfo.CollectiveId));
        setEnvironmentVariable("YT_POOL_TREE", ToString(joblet->TreeId));

        for (const auto& [key, value] : joblet->Task->BuildJobEnvironment()) {
            setEnvironmentVariable(key, value);
        }
    };

    fillEnvironment([&jobSpec] (TStringBuf key, TStringBuf value) {
        AddSharedJobEnvironmentVariable(jobSpec, key, value);
    });

    if (joblet->StartRowIndex >= 0) {
        AddSharedJobEnvironmentVariable(jobSpec, "YT_START_ROW_INDEX", ToString(joblet->StartRowIndex));
    }

    if (jobSpec->has_gpu_check_binary_path()) {
        auto* protoEnvironment = jobSpec->mutable_gpu_check_environment();
        fillEnvironment([protoEnvironment] (TStringBuf key, TStringBuf value) {
            (*protoEnvironment)[key] = value;
        });
    }

    if (joblet->EnabledJobProfiler && joblet->EnabledJobProfiler->Type == EProfilerType::Cuda) {
        auto cudaProfilerEnvironment = !Spec_->CudaProfilerEnvironmentVariables.empty()
            ? Spec_->CudaProfilerEnvironmentVariables
            : Config_->CudaProfilerEnvironmentVariables;

        for (const auto& [name, value] : cudaProfilerEnvironment) {
            jobSpec->add_environment(
                Format("%v=%v", name, value));
        }
    }

    if (SecureVault_) {
        // NB: These environment variables should be added to user job spec, not to the user job spec template.
        // They may contain sensitive information that should not be persisted with a controller.

        // We add a single variable storing the whole secure vault and all top-level scalar values.
        jobSpec->add_environment(Format("%v=%v",
            SecureVaultEnvPrefix,
            ConvertToYsonString(SecureVault_, EYsonFormat::Text)));

        for (const auto& [key, node] : SecureVault_->GetChildren()) {
            std::optional<std::string> value;
            switch (node->GetType()) {
                #define XX(type, cppType) \
                case ENodeType::type: \
                    value = ToString(node->As ## type()->GetValue()); \
                    break;
                ITERATE_SCALAR_YTREE_NODE_TYPES(XX)
                #undef XX
                case ENodeType::Entity:
                    break;
                default:
                    value = ConvertToYsonString(node, EYsonFormat::Text).ToString();
                    break;
            }
            if (value) {
                jobSpec->add_environment(Format("%v_%v=%v", SecureVaultEnvPrefix, key, *value));
            }
        }

        jobSpec->set_enable_secure_vault_variables_in_job_shell(Spec_->EnableSecureVaultVariablesInJobShell);
    }

    if (RetainedJobWithStderrCount_ >= Spec_->MaxStderrCount) {
        jobSpec->set_upload_stderr_if_completed(false);
    }

    if (joblet->StderrTableChunkListId) {
        AddStderrOutputSpecs(jobSpec, joblet);
    }
    if (joblet->CoreTableChunkListId) {
        AddCoreOutputSpecs(jobSpec, joblet);
    }

    if (joblet->UserJobMonitoringDescriptor) {
        auto* monitoringConfig = jobSpec->mutable_monitoring_config();
        monitoringConfig->set_enable(true);
        monitoringConfig->set_job_descriptor(ToString(*joblet->UserJobMonitoringDescriptor));
    }

    joblet->Task->PatchUserJobSpec(jobSpec, joblet);
}

void TOperationControllerBase::AddStderrOutputSpecs(
    NControllerAgent::NProto::TUserJobSpec* jobSpec,
    const TJobletPtr& joblet) const
{
    YT_ASSERT_INVOKER_AFFINITY(JobSpecBuildInvoker_);

    auto* stderrTableSpec = jobSpec->mutable_stderr_table_spec();
    auto* outputSpec = stderrTableSpec->mutable_output_table_spec();
    outputSpec->set_table_writer_options(ToProto(ConvertToYsonString(StderrTable_->TableWriterOptions)));
    outputSpec->set_table_schema(SerializeToWireProto(StderrTable_->TableUploadOptions.TableSchema.Get()));
    ToProto(outputSpec->mutable_chunk_list_id(), joblet->StderrTableChunkListId);

    auto writerConfig = GetStderrTableWriterConfig();
    YT_VERIFY(writerConfig);
    stderrTableSpec->set_blob_table_writer_config(ToProto(ConvertToYsonString(writerConfig)));
}

void TOperationControllerBase::AddCoreOutputSpecs(
    NControllerAgent::NProto::TUserJobSpec* jobSpec,
    const TJobletPtr& joblet) const
{
    YT_ASSERT_INVOKER_AFFINITY(JobSpecBuildInvoker_);

    auto* coreTableSpec = jobSpec->mutable_core_table_spec();
    auto* outputSpec = coreTableSpec->mutable_output_table_spec();
    outputSpec->set_table_writer_options(ToProto(ConvertToYsonString(CoreTable_->TableWriterOptions)));
    outputSpec->set_table_schema(SerializeToWireProto(CoreTable_->TableUploadOptions.TableSchema.Get()));
    ToProto(outputSpec->mutable_chunk_list_id(), joblet->CoreTableChunkListId);

    auto writerConfig = GetCoreTableWriterConfig();
    YT_VERIFY(writerConfig);
    coreTableSpec->set_blob_table_writer_config(ToProto(ConvertToYsonString(writerConfig)));
}

i64 TOperationControllerBase::GetFinalOutputIOMemorySize(
    const TJobIOConfigPtr& ioConfig,
    bool useEstimatedBufferSize) const
{
    i64 result = 0;
    for (const auto& outputTable : OutputTables_) {
        auto bufferSize = useEstimatedBufferSize
            ? GetWriteBufferSize(ioConfig->TableWriter, outputTable->TableWriterOptions)
            : ioConfig->TableWriter->MaxBufferSize;

        if (outputTable->TableWriterOptions->ErasureCodec == NErasure::ECodec::None) {
            i64 maxBufferSize = std::max(
                ioConfig->TableWriter->MaxRowWeight,
                bufferSize);
            result += GetOutputWindowMemorySize(ioConfig) + maxBufferSize;
        } else {
            auto* codec = NErasure::GetCodecOrThrow(outputTable->TableWriterOptions->ErasureCodec);
            const auto& codecParams = codec->GetParams();

            if (outputTable->TableWriterOptions->EnableStripedErasure) {
                // Table writer buffers.
                result += std::max(
                    ioConfig->TableWriter->MaxRowWeight,
                    ioConfig->TableWriter->MaxBufferSize);
                // Erasure writer buffer.
                result += ioConfig->TableWriter->ErasureWindowSize;
                // Encoding writer buffer.
                result += ioConfig->TableWriter->EncodeWindowSize;
                // Part writer buffers.
                result += ioConfig->TableWriter->SendWindowSize * codecParams.TotalPartCount;
            } else {
                double replicationFactor = (double) codecParams.TotalPartCount / codecParams.DataPartCount;
                result += static_cast<i64>(ioConfig->TableWriter->DesiredChunkSize * replicationFactor);
            }
        }
    }
    return result;
}

void TOperationControllerBase::UpdateWriteBufferMemoryAlert(TJobId jobId, i64 currentMemory, i64 previousMemory)
{
    constexpr int SubAlertCount = 5;
    constexpr int AlertLimit = 5;

    TOverrunTableWriteBufferMemoryInfo overrunTableWriteBufferMemoryInfo(
        jobId,
        previousMemory,
        currentMemory);

    if (overrunTableWriteBufferMemoryInfo.GetRelativeDifference() > Config_->WriteBufferMemoryOverrunAlertFactor)
    {
        auto guard = Guard(OverrunWriteBufferMemoryPerJobLock_);
        OverrunWriteBufferMemoryPerJob_.emplace(overrunTableWriteBufferMemoryInfo);

        if (std::size(OverrunWriteBufferMemoryPerJob_) > AlertLimit) {
            OverrunWriteBufferMemoryPerJob_.erase(std::prev(OverrunWriteBufferMemoryPerJob_.end()));
        }

        auto alert = TError("Some jobs began to consume more memory to write tables");

        std::for_each_n(
            OverrunWriteBufferMemoryPerJob_.begin(),
            std::min<int>(SubAlertCount, std::ssize(OverrunWriteBufferMemoryPerJob_)),
            [&] (const TOverrunTableWriteBufferMemoryInfo& info) {
                auto subAlert = TError("More memory was allocated for write buffers with an estimated size than for buffers with a fixed size")
                    .With("job_id", ToString(info.GetJobId()))
                    .With("difference", info.GetRelativeDifference())
                    .With("memory_with_fixed_buffers", info.GetReservedMemoryForJobProxyWithFixedBuffer())
                    .With("memory_with_estimated_buffers", info.GetReservedMemoryForJobProxyWithEstimatedBuffer());
                alert.MutableInnerErrors()->emplace_back(std::move(subAlert));
            });

        SetOperationAlert(EOperationAlertType::WriteBufferMemoryOverrun, alert);
    }
}

i64 TOperationControllerBase::GetFinalIOMemorySize(
    const TJobIOConfigPtr& ioConfig,
    bool useEstimatedBufferSize,
    const TChunkStripeStatisticsVector& stripeStatistics) const
{
    i64 result = 0;
    for (const auto& stat : stripeStatistics) {
        result += GetInputIOMemorySize(ioConfig, stat);
    }
    result += GetFinalOutputIOMemorySize(ioConfig, useEstimatedBufferSize);
    return result;
}

void TOperationControllerBase::ValidateUserFileCount(const TUserJobSpecPtr& spec, const std::string& operation)
{
    if (std::ssize(spec->FilePaths) > Config_->MaxUserFileCount) {
        THROW_ERROR_EXCEPTION("Too many user files in %v: maximum allowed %v, actual %v",
            operation,
            Config_->MaxUserFileCount,
            spec->FilePaths.size());
    }
}

void TOperationControllerBase::OnExecNodesUpdated()
{ }

int TOperationControllerBase::GetAvailableExecNodeCount() const
{
    return AvailableExecNodeCount_;
}

const TExecNodeDescriptorMap& TOperationControllerBase::GetOnlineSuitableExecNodeDescriptors() const
{
    return *OnlineSuitableExecNodeDescriptors_;
}

const TExecNodeDescriptorMap& TOperationControllerBase::GetSuitableExecNodeDescriptors() const
{
    return *SuitableExecNodeDescriptors_;
}

void TOperationControllerBase::UpdateExecNodes()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    int onlineExecNodeCount = Host_->GetAvailableExecNodeCount();
    auto suitableExecNodeDescriptors = Host_->GetExecNodeDescriptors(FinalSchedulingTagFilter_, /*onlineOnly*/ false);
    auto onlineSuitableExecNodeDescriptors = Host_->GetExecNodeDescriptors(FinalSchedulingTagFilter_, /*onlineOnly*/ true);
    auto maxAvailableResources = Host_->GetMaxAvailableResources(FinalSchedulingTagFilter_);

    const auto& controllerInvoker = GetCancelableInvoker();
    controllerInvoker->Invoke(
        BIND([
            =,
            this,
            weakThis = MakeWeak(this),
            suitableExecNodeDescriptors = std::move(suitableExecNodeDescriptors),
            onlineSuitableExecNodeDescriptors = std::move(onlineSuitableExecNodeDescriptors)
        ] () mutable {
            auto this_ = weakThis.Lock();
            if (!this_) {
                return;
            }

            AvailableExecNodeCount_ = onlineExecNodeCount;
            CachedMaxAvailableExecNodeResources_ = maxAvailableResources;

            auto assign = [] (auto* variable, auto value) {
                auto oldValue = *variable;
                *variable = std::move(value);

                // Offload old value destruction to a large thread pool.
                DestroyViaHeavyInvoker(std::move(oldValue));
            };

            assign(&SuitableExecNodeDescriptors_, std::move(suitableExecNodeDescriptors));
            assign(&OnlineSuitableExecNodeDescriptors_, std::move(onlineSuitableExecNodeDescriptors));

            OnExecNodesUpdated();

            YT_TLOG_DEBUG("Exec nodes information updated")
                .With("OnlineSuitableExecNodeCount", OnlineSuitableExecNodeDescriptors_->size())
                .With("SuitableExecNodeCount", SuitableExecNodeDescriptors_->size())
                .With("OnlineExecNodeCount", AvailableExecNodeCount_);
        }));
}

bool TOperationControllerBase::ShouldSkipSanityCheck()
{
    if (GetAvailableExecNodeCount() < Config_->SafeOnlineNodeCount) {
        return true;
    }

    if (TInstant::Now() < Host_->GetConnectionTime() + Config_->SafeSchedulerOnlineTime) {
        return true;
    }

    if (!CachedMaxAvailableExecNodeResources_) {
        return true;
    }

    if (TInstant::Now() < StartTime_ + Spec_->SanityCheckDelay) {
        return true;
    }

    if (GetSuitableExecNodeDescriptors().empty() && !Config_->FailOperationsInEmptyTrees) {
        YT_TLOG_DEBUG("Skipping sanity check because no suitable nodes are available");
        return true;
    }

    return false;
}

void TOperationControllerBase::InferSchemaFromInput(const TSortColumns& sortColumns)
{
    // We infer schema only for operations with one output table.
    YT_VERIFY(OutputTables_.size() == 1);
    YT_VERIFY(InputManager_->GetInputTables().size() >= 1);

    OutputTables_[0]->TableUploadOptions.SchemaMode = InputManager_->GetInputTables()[0]->SchemaMode;
    for (const auto& table : InputManager_->GetInputTables()) {
        if (table->SchemaMode != OutputTables_[0]->TableUploadOptions.SchemaMode) {
            THROW_ERROR_EXCEPTION("Cannot infer output schema from input, tables have different schema modes")
                .With("input_table1_path", table->GetPath())
                .With("input_table1_schema_mode", table->SchemaMode)
                .With("input_table2_path", InputManager_->GetInputTables()[0]->GetPath())
                .With("input_table2_schema_mode", InputManager_->GetInputTables()[0]->SchemaMode);
        }
    }

    auto replaceStableNamesWithNames = [] (const TTableSchemaPtr& schema) {
        auto newColumns = schema->Columns();
        for (auto& newColumn : newColumns) {
            newColumn.SetStableName(TColumnStableName(newColumn.Name()));
        }
        return New<TTableSchema>(std::move(newColumns), schema->IsStrict(), schema->IsUniqueKeys());
    };

    if (OutputTables_[0]->TableUploadOptions.SchemaMode == ETableSchemaMode::Weak) {
        OutputTables_[0]->TableUploadOptions.TableSchema = TTableSchema::FromSortColumns(sortColumns);
    } else {
        auto resultSchema = replaceStableNamesWithNames(InputManager_->GetInputTables()[0]->Schema)
            ->ToSortedStrippedColumnAttributes();
        auto canonizedResultSchema = resultSchema
            ->ToStrippedColumnAttributes()
            ->ToCanonical();

        for (const auto& table : InputManager_->GetInputTables()) {
            auto currentSchema = replaceStableNamesWithNames(table->Schema)
                ->ToSortedStrippedColumnAttributes();
            auto currentCanonizedSchema = currentSchema
                ->ToStrippedColumnAttributes()
                ->ToCanonical();

            if (*canonizedResultSchema != *currentCanonizedSchema) {
                if (Config_->EnableMergeSchemasDuringSchemaInfer) {
                    try {
                        resultSchema = MergeTableSchemas(
                            resultSchema,
                            currentSchema);
                    } catch (const std::exception& ex) {
                        THROW_ERROR_EXCEPTION(
                            NTableClient::EErrorCode::IncompatibleSchemas,
                            "Cannot infer output schema from input in strong schema mode "
                            "since tables have incompatible schemas")
                            .With(ex);
                    }
                    canonizedResultSchema = resultSchema
                        ->ToStrippedColumnAttributes()
                        ->ToCanonical();
                } else {
                    THROW_ERROR_EXCEPTION(
                        NTableClient::EErrorCode::IncompatibleSchemas,
                        "Cannot infer output schema from input in strong schema mode since "
                        "\"enable_merge_schemas_during_schema_infer\" is %%false")
                        .With("lhs_schema", InputManager_->GetInputTables()[0]->Schema)
                        .With("rhs_schema", table->Schema);
                }
            }
        }

        OutputTables_[0]->TableUploadOptions.TableSchema = replaceStableNamesWithNames(resultSchema)
            ->ToSorted(sortColumns)
            ->ToSortedStrippedColumnAttributes()
            ->ToCanonical();

        if (InputManager_->GetInputTables()[0]->Schema->HasNontrivialSchemaModification()) {
            OutputTables_[0]->TableUploadOptions.TableSchema =
                OutputTables_[0]->TableUploadOptions.TableSchema->SetSchemaModification(
                    InputManager_->GetInputTables()[0]->Schema->GetSchemaModification());
        }
    }

    FilterOutputSchemaByInputColumnSelectors(sortColumns);
}

void TOperationControllerBase::InferSchemaFromInputOrdered()
{
    // We infer schema only for operations with one output table.
    YT_VERIFY(OutputTables_.size() == 1);
    YT_VERIFY(InputManager_->GetInputTables().size() >= 1);

    auto& outputUploadOptions = OutputTables_[0]->TableUploadOptions;

    if (InputManager_->GetInputTables().size() == 1 && outputUploadOptions.UpdateMode == EUpdateMode::Overwrite) {
        // If only one input table given, we inherit the whole schema including column attributes.
        outputUploadOptions.SchemaMode = InputManager_->GetInputTables()[0]->SchemaMode;
        outputUploadOptions.TableSchema = InputManager_->GetInputTables()[0]->Schema;
        FilterOutputSchemaByInputColumnSelectors(/*sortColumns*/{});
        return;
    }

    InferSchemaFromInput();
}

void TOperationControllerBase::FilterOutputSchemaByInputColumnSelectors(const TSortColumns& sortColumns)
{
    THashSet<std::string> selectedColumns;
    for (const auto& table : InputManager_->GetInputTables()) {
        if (auto selectors = table->Path.GetColumns()) {
            std::ranges::move(*selectors, std::inserter(selectedColumns, selectedColumns.end()));
        } else {
            return;
        }
    }

    auto& outputSchema = OutputTables_[0]->TableUploadOptions.TableSchema;

    for (const auto& sortColumn : sortColumns) {
        if (!selectedColumns.contains(sortColumn.Name)) {
            THROW_ERROR_EXCEPTION("Sort column %Qv is discarded by input column selectors", sortColumn.Name)
                .With("sort_columns", sortColumns)
                .With("selected_columns", selectedColumns);
        }
    }

    outputSchema = outputSchema->Filter(selectedColumns);
}

void TOperationControllerBase::ValidateOutputSchemaOrdered() const
{
    YT_VERIFY(OutputTables_.size() == 1);
    YT_VERIFY(InputManager_->GetInputTables().size() >= 1);

    if (InputManager_->GetInputTables().size() > 1 && OutputTables_[0]->TableUploadOptions.TableSchema->IsSorted()) {
        THROW_ERROR_EXCEPTION("Cannot generate sorted output for ordered operation with multiple input tables")
            .With("output_schema", *OutputTables_[0]->TableUploadOptions.TableSchema);
    }
}

void TOperationControllerBase::ValidateOutputSchemaCompatibility(TTableSchemaCompatibilityOptions options) const
{
    YT_VERIFY(OutputTables_.size() == 1);

    for (const auto& inputTable : InputManager_->GetInputTables()) {
        if (inputTable->SchemaMode == ETableSchemaMode::Strong) {
            const auto& [compatibility, error] = CheckTableSchemaCompatibility(
                *inputTable->Schema->Filter(inputTable->Path.GetColumns()),
                *OutputTables_[0]->TableUploadOptions.GetUploadSchema(),
                options);
            if (compatibility < ESchemaCompatibility::RequireValidation) {
                // NB for historical reasons we consider optional<T> to be compatible with T when T is simple
                // check is performed during operation.
                THROW_ERROR_EXCEPTION(error);
            }
        }
    }
}

void TOperationControllerBase::ValidateSchemaInferenceMode(ESchemaInferenceMode schemaInferenceMode) const
{
    YT_VERIFY(OutputTables_.size() == 1);
    if (OutputTables_[0]->Dynamic && schemaInferenceMode != ESchemaInferenceMode::Auto) {
        THROW_ERROR_EXCEPTION("Only schema inference mode %Qlv is allowed for dynamic table in output",
            ESchemaInferenceMode::Auto);
    }
}

void TOperationControllerBase::ValidateOutputSchemaComputedColumnsCompatibility() const
{
    YT_VERIFY(OutputTables_.size() == 1);

    if (!OutputTables_[0]->TableUploadOptions.TableSchema->HasComputedColumns()) {
        return;
    }

    for (const auto& inputTable : InputManager_->GetInputTables()) {
        if (inputTable->SchemaMode == ETableSchemaMode::Strong) {
            auto filteredInputTableSchema = inputTable->Schema->Filter(inputTable->Path.GetColumns());
            ValidateComputedColumnsCompatibility(
                *filteredInputTableSchema,
                *OutputTables_[0]->TableUploadOptions.TableSchema.Get())
                .ThrowOnError();
            ValidateComputedColumns(*filteredInputTableSchema, /*isTableDynamic*/ false);
        } else {
            THROW_ERROR_EXCEPTION("Schemas of input tables must be strict "
                "if output table has computed columns");
        }
    }
}

void TOperationControllerBase::ValidateNoHunkKeyColumns() const
{
    YT_VERIFY(OutputTables_.size() == 1);

    for (const auto& column : OutputTables_[0]->TableUploadOptions.TableSchema->Columns()) {
        if (column.SortOrder() && column.MaxInlineHunkSize()) {
            THROW_ERROR_EXCEPTION("Key column \"%v\" cannot have attribute \"max_inline_hunk_size\"",
                column.Name());
        }
    }
}

void TOperationControllerBase::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, SnapshotIndex_);
    PHOENIX_REGISTER_FIELD(8, UnavailableIntermediateChunkCount_);

    // COMPAT(yuryalekseev)
    PHOENIX_REGISTER_FIELD(9, TeleportedOutputRowCount_,
        .SinceVersion(ESnapshotVersion::TeleportedOutputRowCount));

    PHOENIX_REGISTER_FIELD(10, InputManager_);
    PHOENIX_REGISTER_FIELD(11, OutputNodeDirectory_);
    PHOENIX_REGISTER_FIELD(12, InputStreamDirectory_);
    PHOENIX_REGISTER_FIELD(13, OutputTables_);
    PHOENIX_REGISTER_FIELD(14, StderrTable_);
    PHOENIX_REGISTER_FIELD(15, CoreTable_);
    // COMPAT(coteeq)
    PHOENIX_REGISTER_DELETED_FIELD(16, TNodeDirectoryPtr, OutputNodeDirectory_, ESnapshotVersion::DropDuplicateOutputNodeDirectory);
    PHOENIX_REGISTER_FIELD(17, IntermediateTable_);

    PHOENIX_REGISTER_FIELD(18, UserJobFiles_,
        .template Serializer<TMapSerializer<TDefaultSerializer, TDefaultSerializer, TUnsortedTag>>());
    PHOENIX_REGISTER_FIELD(19, LivePreviewChunks_,
        .template Serializer<TMapSerializer<TDefaultSerializer, TDefaultSerializer, TUnsortedTag>>());
    PHOENIX_REGISTER_FIELD(20, Tasks_);
    PHOENIX_REGISTER_FIELD(22, IntermediateOutputCellTagList_);
    PHOENIX_REGISTER_FIELD(23, CellTagToRequiredOutputChunkListCount_);
    PHOENIX_REGISTER_FIELD(82, CellTagToRequiredOutputHunkChunkListCount_);
    PHOENIX_REGISTER_FIELD(24, CellTagToRequiredDebugChunkListCount_);
    registrar.template PropertyField<25,
        [] (const TThis* this_) {
            return this_->CachedPendingJobCount_.Load();
        },
        [] (TThis* this_, TCompositePendingJobCount pendingJobCount) {
            this_->CachedPendingJobCount_.Store(pendingJobCount);
        }>("PendingJobCount_")();
    PHOENIX_REGISTER_FIELD(26, CachedNeededResources_);
    PHOENIX_REGISTER_FIELD(27, ChunkOriginMap_);

    // COMPAT(pogorelov)
    PHOENIX_REGISTER_FIELD(28, AllocationMap_);
    PHOENIX_REGISTER_FIELD(29, RunningJobCount_,
        .SinceVersion(ESnapshotVersion::AllocationMap));

    PHOENIX_REGISTER_FIELD(30, JobIndexGenerator_);
    PHOENIX_REGISTER_FIELD(31, AggregatedFinishedJobStatistics_);
    PHOENIX_REGISTER_FIELD(32, ScheduleAllocationStatistics_);
    PHOENIX_REGISTER_FIELD(33, RowCountLimitTableIndex_);
    PHOENIX_REGISTER_FIELD(34, RowCountLimit_);
    PHOENIX_REGISTER_FIELD(35, EstimatedInputDataSizeHistogram_);
    PHOENIX_REGISTER_FIELD(36, InputDataSizeHistogram_);
    PHOENIX_REGISTER_FIELD(37, RetainedJobWithStderrCount_);
    PHOENIX_REGISTER_FIELD(38, RetainedJobsCoreInfoCount_);
    PHOENIX_REGISTER_FIELD(39, RetainedJobCount_);
    PHOENIX_REGISTER_FIELD(40, JobSpecCompletedArchiveCount_);
    PHOENIX_REGISTER_FIELD(41, FailedJobCount_);
    PHOENIX_REGISTER_FIELD(42, Sink_);
    PHOENIX_REGISTER_FIELD(43, AutoMergeTask_);
    PHOENIX_REGISTER_FIELD(44, AutoMergeDirector_,
        .template Serializer<TUniquePtrSerializer<>>());
    PHOENIX_REGISTER_FIELD(45, DataFlowGraph_);
    // COMPAT(galtsev)
    PHOENIX_REGISTER_FIELD(46, LivePreviews_,
        .template Serializer<TDerefSerializer<>>());
    PHOENIX_REGISTER_FIELD(47, AvailableExecNodesObserved_);
    PHOENIX_REGISTER_FIELD(48, BannedNodeIds_);
    PHOENIX_REGISTER_FIELD(49, PathToOutputTable_);

    // COMPAT(coteeq)
    PHOENIX_REGISTER_DELETED_FIELD(50, TSerializableAccessControlList, Acl_, ESnapshotVersion::AccessControlRule);
    PHOENIX_REGISTER_DELETED_FIELD(51, std::optional<std::string>, AcoName_, ESnapshotVersion::AccessControlRule);

    PHOENIX_REGISTER_FIELD(80, AccessControlRule_,
        .SinceVersion(ESnapshotVersion::AccessControlRule)
        .template Serializer<TAtomicObjectSerializer<>>());

    PHOENIX_REGISTER_FIELD(52, BannedTreeIds_);
    PHOENIX_REGISTER_FIELD(54, JobMetricsDeltaPerTree_);
    PHOENIX_REGISTER_FIELD(55, TotalTimePerTree_);
    PHOENIX_REGISTER_FIELD(56, CompletedRowCount_);
    PHOENIX_REGISTER_FIELD(57, AutoMergeEnabled_);
    PHOENIX_REGISTER_FIELD(59, StandardStreamDescriptors_);
    PHOENIX_REGISTER_FIELD(60, MainResourceConsumptionPerTree_);
    PHOENIX_REGISTER_FIELD(61, EnableMasterResourceUsageAccounting_);
    PHOENIX_REGISTER_FIELD(62, AccountResourceUsageLeaseMap_);
    PHOENIX_REGISTER_FIELD(63, TotalJobCounter_);

    PHOENIX_REGISTER_FIELD(64, AlertManager_);

    PHOENIX_REGISTER_FIELD(65, FastIntermediateMediumLimit_);

    PHOENIX_REGISTER_FIELD(66, BaseLayer_);
    PHOENIX_REGISTER_FIELD(67, JobExperiment_);

    // COMPAT(eshcherbin): Field index 68 was taken by InitialMinNeededResources_ which is removed since ESnapshotVersion::GroupedNeededResources.

    PHOENIX_REGISTER_FIELD(69, JobAbortsUntilOperationFailure_);

    PHOENIX_REGISTER_FIELD(70, MonitoredUserJobCount_,
        .SinceVersion(ESnapshotVersion::PersistMonitoringCounts));
    PHOENIX_REGISTER_FIELD(71, MonitoredUserJobAttemptCount_,
        .SinceVersion(ESnapshotVersion::PersistMonitoringCounts));
    PHOENIX_REGISTER_FIELD(72, RegisteredMonitoringDescriptorCount_,
        .SinceVersion(ESnapshotVersion::PersistMonitoringCounts));

    PHOENIX_REGISTER_FIELD(78, MonitoringDescriptorPool_,
        .SinceVersion(ESnapshotVersion::MonitoringDescriptorsPreserving));

    PHOENIX_REGISTER_FIELD(73, UnknownExitCodeFailCount_,
        .SinceVersion(ESnapshotVersion::JobFailTolerance));
    PHOENIX_REGISTER_FIELD(74, NoExitCodeFailCount_,
        .SinceVersion(ESnapshotVersion::JobFailTolerance));
    PHOENIX_REGISTER_FIELD(75, FailCountsPerKnownExitCode_,
        .SinceVersion(ESnapshotVersion::JobFailTolerance));

    PHOENIX_REGISTER_FIELD(76, OverrunWriteBufferMemoryPerJob_,
        .SinceVersion(ESnapshotVersion::TableWriteBufferEstimation));

    PHOENIX_REGISTER_FIELD(77, InitialGroupedNeededResources_,
        .SinceVersion(ESnapshotVersion::GroupedNeededResources));

    PHOENIX_REGISTER_FIELD(79, EstimatedInputStatistics_);

    PHOENIX_REGISTER_FIELD(81, HighThreadCountJobPerTask_,
        .SinceVersion(ESnapshotVersion::HighThreadCountJobPerTask));

    PHOENIX_REGISTER_FIELD(83, JournalNbdSpecs_,
        .template Serializer<TMapSerializer<
            TDefaultSerializer,
            TMapSerializer<TDefaultSerializer, TDefaultSerializer, TUnsortedTag>,
            TUnsortedTag>>()
        .SinceVersion(ESnapshotVersion::JournalNbd));

    PHOENIX_REGISTER_FIELD(84, PeakMemoryUsage_,
        .SinceVersion(ESnapshotVersion::FixMissingFieldPersistence));

    // NB: Keep this at the end of persist as it requires some of the previous
    // fields to be already initialized.
    registrar.AfterLoad([] (TThis* this_, auto& /*context*/) {
        this_->InputManager_->InitializeClients(this_->InputClient_);
        this_->InitUpdatingTables();
    });
}

void TOperationControllerBase::ValidateRevivalAllowed() const
{
    if (HasJobUniquenessRequirements()) {
        THROW_ERROR_EXCEPTION(
            NScheduler::EErrorCode::OperationFailedOnJobRestart,
            "Cannot revive operation when spec option \"fail_on_job_restart\" is set")
                .With("operation_type", OperationType_)
                .With("reason", EFailOnJobRestartReason::RevivalIsForbidden);
    }
}

void TOperationControllerBase::ValidateSnapshot() const
{ }

std::vector<TUserJobSpecPtr> TOperationControllerBase::GetUserJobSpecs() const
{
    return {};
}

EIntermediateChunkUnstageMode TOperationControllerBase::GetIntermediateChunkUnstageMode() const
{
    return EIntermediateChunkUnstageMode::OnSnapshotCompleted;
}

TBlobTableWriterConfigPtr TOperationControllerBase::GetStderrTableWriterConfig() const
{
    return nullptr;
}

std::optional<TRichYPath> TOperationControllerBase::GetStderrTablePath() const
{
    return std::nullopt;
}

TBlobTableWriterConfigPtr TOperationControllerBase::GetCoreTableWriterConfig() const
{
    return nullptr;
}

std::optional<TRichYPath> TOperationControllerBase::GetCoreTablePath() const
{
    return std::nullopt;
}

bool TOperationControllerBase::GetEnableCudaGpuCoreDump() const
{
    return false;
}

void TOperationControllerBase::OnChunksReleased(int /*chunkCount*/)
{ }

TTableWriterOptionsPtr TOperationControllerBase::GetIntermediateTableWriterOptions() const
{
    auto options = New<NTableClient::TTableWriterOptions>();
    options->Account = Spec_->IntermediateDataAccount;
    options->ChunksVital = false;
    options->ChunksMovable = false;
    options->ReplicationFactor = Spec_->IntermediateDataReplicationFactor;
    options->MediumName = Spec_->IntermediateDataMediumName;
    options->CompressionCodec = Spec_->IntermediateCompressionCodec;
    // Distribute intermediate chunks uniformly across storage locations.
    options->PlacementId = GetOperationId().Underlying();
    // We do not use the extended value statistics for intermediate data, calculating those is wasteful.
    options->EnableColumnarValueStatistics = false;
    // NB(levysotsky): Don't set table_index for intermediate streams
    // as we store table indices directly in rows of intermediate chunk.
    return options;
}

TOutputStreamDescriptorPtr TOperationControllerBase::GetIntermediateStreamDescriptorTemplate() const
{
    auto descriptor = New<TOutputStreamDescriptor>();
    descriptor->CellTags = IntermediateOutputCellTagList_;

    descriptor->TableWriterOptions = GetIntermediateTableWriterOptions();

    if (IsFastIntermediateMediumEnabled()) {
        descriptor->SlowMedium = descriptor->TableWriterOptions->MediumName;
        descriptor->TableWriterOptions->MediumName = Config_->FastIntermediateMedium;
        if (auto tableWriterConfig = Spec_->FastIntermediateMediumTableWriterConfig) {
            descriptor->TableWriterOptions->ReplicationFactor = tableWriterConfig->UploadReplicationFactor;
            descriptor->TableWriterOptions->ErasureCodec = tableWriterConfig->ErasureCodec;
            descriptor->TableWriterOptions->EnableStripedErasure = false; // TODO(galtsev): use tableWriterConfig->EnableStripedErasure when the striped erasure reader is implemented, see YT-24207
        }
        YT_TLOG_INFO("Fast intermediate medium enabled")
            .With("FastMedium", descriptor->TableWriterOptions->MediumName)
            .With("SlowMedium", descriptor->SlowMedium)
            .With("FastMediumLimit", GetFastIntermediateMediumLimit())
            .With("ReplicationFactor", descriptor->TableWriterOptions->ReplicationFactor)
            .With("ErasureCodec", descriptor->TableWriterOptions->ErasureCodec)
            .With("EnableStripedErasure", descriptor->TableWriterOptions->EnableStripedErasure);
    }

    descriptor->TableWriterConfig = MakeIntermediateTableWriterConfig(Spec_, IsFastIntermediateMediumEnabled());

    descriptor->RequiresRecoveryInfo = true;
    return descriptor;
}

void TOperationControllerBase::ReleaseIntermediateStripeList(const NChunkPools::TChunkStripeListPtr& stripeList)
{
    switch (GetIntermediateChunkUnstageMode()) {
        case EIntermediateChunkUnstageMode::OnJobCompleted: {
            auto chunks = GetStripeListChunks(stripeList);
            AddChunksToUnstageList(chunks);
            OnChunksReleased(stripeList->GetAggregateStatistics().ChunkCount);
            break;
        }
        case EIntermediateChunkUnstageMode::OnSnapshotCompleted: {
            IntermediateStripeListReleaseQueue_.Push(stripeList);
            break;
        }
        default:
            YT_ABORT();
    }
}

const TDataFlowGraphPtr& TOperationControllerBase::GetDataFlowGraph() const
{
    return DataFlowGraph_;
}

void TOperationControllerBase::TLivePreviewChunkDescriptor::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, VertexDescriptor);
    PHOENIX_REGISTER_FIELD(2, LivePreviewIndex);
}

void TOperationControllerBase::TResourceUsageLeaseInfo::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, LeaseId);
    PHOENIX_REGISTER_FIELD(2, DiskQuota);
}

void TOperationControllerBase::RegisterLivePreviewChunk(
    const TDataFlowGraph::TVertexDescriptor& vertexDescriptor,
    int index,
    const TInputChunkPtr& chunk)
{
    YT_VERIFY(LivePreviewChunks_.emplace(
        chunk,
        TLivePreviewChunkDescriptor{vertexDescriptor, index}).second);

    auto result = DataFlowGraph_->TryRegisterLivePreviewChunk(vertexDescriptor, index, chunk);
    if (!result.IsOK()) {
        static constexpr auto Message = "Error registering a chunk in a live preview";
        auto tableName = "output_" + ToString(index);
        if (Config_->FailOperationOnErrorsInLivePreview) {
            THROW_ERROR_EXCEPTION(Message)
                .With("table_name", tableName)
                .With("chunk_id", chunk->GetChunkId());
        }
        YT_TLOG_WARNING(Message)
            .With("TableName", tableName)
            .With("ChunkId", chunk->GetChunkId())
            .With(result);
    }

    if (vertexDescriptor == GetOutputLivePreviewVertexDescriptor()) {
        auto tableName = "output_" + ToString(index);
        AttachToLivePreview(tableName, chunk);
    }
}

const IThroughputThrottlerPtr& TOperationControllerBase::GetJobSpecSliceThrottler() const
{
    return Host_->GetJobSpecSliceThrottler();
}

// TODO(gritukan): Should this method exist?
void TOperationControllerBase::FinishTaskInput(const TTaskPtr& task)
{
    task->FinishInput();
    task->RegisterInGraph(TDataFlowGraph::SourceDescriptor);
}

const std::vector<TTaskPtr>& TOperationControllerBase::GetTasks() const
{
    return Tasks_;
}

void TOperationControllerBase::SetOperationAlert(EOperationAlertType alertType, const TError& alert)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto guard = Guard(AlertsLock_);

    auto& existingAlert = Alerts_[alertType];
    if (alert.IsOK() && !existingAlert.IsOK()) {
        YT_TLOG_DEBUG("Alert reset")
            .With("Type", alertType);
    } else if (!alert.IsOK() && existingAlert.IsOK()) {
        YT_TLOG_DEBUG("Alert set")
            .With("Type", alertType)
            .With(alert);
    } else if (!alert.IsOK() && !existingAlert.IsOK()) {
        YT_TLOG_DEBUG("Alert updated")
            .With("Type", alertType)
            .With(alert);
    }

    existingAlert = alert;
}

bool TOperationControllerBase::IsCompleted() const
{
    return !AutoMergeTask_ || AutoMergeTask_->IsCompleted();
}

std::string TOperationControllerBase::WriteCoreDump() const
{
    // Save `this` explicitly to simplify debugging a core dump in GDB.
    const auto* this_ = this;
    DoNotOptimizeAway(this_);

    const auto& coreDumper = Host_->GetCoreDumper();
    if (!coreDumper) {
        THROW_ERROR_EXCEPTION("Core dumper is not set up");
    }
    return coreDumper->WriteCoreDump(CoreNotes_, "rpc_call").Path;
}

void TOperationControllerBase::RegisterOutputRows(i64 count, int tableIndex)
{
    if (RowCountLimitTableIndex_ && *RowCountLimitTableIndex_ == tableIndex && !IsFinished()) {
        CompletedRowCount_ += count;
        if (CompletedRowCount_ >= RowCountLimit_) {
            YT_TLOG_INFO("Row count limit is reached")
                .With("CompletedRowCount", CompletedRowCount_)
                .With("RowCountLimit", RowCountLimit_);
            OnOperationCompleted(/*interrupted*/ true);
        }
    }
}

std::optional<int> TOperationControllerBase::GetRowCountLimitTableIndex()
{
    return RowCountLimitTableIndex_;
}

void TOperationControllerBase::LoadSnapshot(const NYT::NControllerAgent::TOperationSnapshot& snapshot)
{
    DoLoadSnapshot(snapshot);
}

void TOperationControllerBase::RegisterOutputTables(const std::vector<TRichYPath>& outputTablePaths)
{
    std::vector<IPersistentChunkPoolInputPtr> sinks;
    sinks.reserve(outputTablePaths.size());
    for (const auto& outputTablePath : outputTablePaths) {
        auto it = PathToOutputTable_.find(outputTablePath.GetPath());
        if (it != PathToOutputTable_.end()) {
            const auto& lhsAttributes = it->second->Path.Attributes();
            const auto& rhsAttributes = outputTablePath.Attributes();
            if (lhsAttributes != rhsAttributes) {
                THROW_ERROR_EXCEPTION("Output table %v appears twice with different attributes", outputTablePath.GetPath())
                    .With("lhs_attributes", lhsAttributes)
                    .With("rhs_attributes", rhsAttributes);
            }
            continue;
        }
        auto table = New<TOutputTable>(outputTablePath, EOutputTableType::Output);
        table->TableIndex = OutputTables_.size();
        auto rowCountLimit = table->Path.GetRowCountLimit();
        if (rowCountLimit) {
            if (RowCountLimitTableIndex_) {
                THROW_ERROR_EXCEPTION("Only one output table with \"row_count_limit\" is supported");
            }
            RowCountLimitTableIndex_ = table->TableIndex;
            RowCountLimit_ = *rowCountLimit;
        }

        sinks.emplace_back(New<TSink>(this, table->TableIndex));
        OutputTables_.emplace_back(table);
        PathToOutputTable_[outputTablePath.GetPath()] = table;
    }

    Sink_ = CreateMultiChunkPoolInput(std::move(sinks));
}

void TOperationControllerBase::DoAbortJob(
    TJobletPtr joblet,
    EAbortReason abortReason,
    bool requestJobTrackerJobAbortion,
    bool force)
{
    // NB(renadeen): there must be no context switches before call OnJobAborted.

    auto jobId = joblet->JobId;

    if (!force && !ShouldProcessJobEvents()) {
        YT_TLOG_DEBUG("Job events processing disabled, abort skipped")
            .With("JobId", joblet->JobId)
            .With("OperationState", State_.load());
        return;
    }

    if (requestJobTrackerJobAbortion) {
        Host_->AbortJob(joblet->JobId, abortReason, /*requestNewJob*/ false);
    }

    OnJobAborted(std::move(joblet), CreateAbortedJobSummary(jobId, abortReason));
}

void TOperationControllerBase::AbortJob(TJobId jobId, EAbortReason abortReason)
{
    auto joblet = FindJoblet(jobId);
    if (!joblet) {
        YT_TLOG_DEBUG("Ignore stale job abort request")
            .With("JobId", jobId)
            .With("AbortReason", abortReason);

        return;
    }

    YT_TLOG_DEBUG("Aborting job by controller request")
        .With("JobId", jobId)
        .With("AbortReason", abortReason);

    DoAbortJob(std::move(joblet), abortReason, /*requestJobTrackerJobAbortion*/ true, /*force*/ false);
}

bool TOperationControllerBase::CanInterruptJobs() const
{
    return
        Config_->EnableJobInterrupts &&
        Spec_->EnableJobInterrupts &&
        InputManager_->CanInterruptJobs();
}

void TOperationControllerBase::InterruptJob(TJobId jobId, EInterruptionReason reason)
{
    InterruptJob(
        jobId,
        reason,
        /*timeout*/ TDuration::Zero());
}

void TOperationControllerBase::HandleJobReport(const TJobletPtr& joblet, TControllerJobReport&& jobReport) const
{
    Host_->GetJobReporter()->HandleJobReport(
        std::move(jobReport)
            .OperationId(OperationId_)
            .JobId(joblet->JobId)
            .Address(NNodeTrackerClient::GetDefaultAddress(joblet->NodeDescriptor.Addresses))
            .Addresses(joblet->NodeDescriptor.Addresses)
            .Ttl(joblet->ArchiveTtl)
            .AllocationId(AllocationIdFromJobId(joblet->JobId)));
}

void TOperationControllerBase::OnCompetitiveJobScheduled(const TJobletPtr& joblet, EJobCompetitionType competitionType)
{
    ReportJobHasCompetitors(joblet, competitionType);
    // Original job could be finished and another speculative still running.
    if (auto originalJob = FindJoblet(joblet->CompetitionIds[competitionType])) {
        ReportJobHasCompetitors(originalJob, competitionType);
    }
}

void TOperationControllerBase::ReportJobHasCompetitors(const TJobletPtr& joblet, EJobCompetitionType competitionType)
{
    if (!joblet->HasCompetitors[competitionType]) {
        joblet->HasCompetitors[competitionType] = true;

        HandleJobReport(joblet, TControllerJobReport()
            .HasCompetitors(/*hasCompetitors*/ true, competitionType));
    }
}

void TOperationControllerBase::RegisterTestingSpeculativeJobIfNeeded(TTask& task, TAllocationId allocationId)
{
    //! NB(arkady-e1ppa): we always have one joblet per allocation.
    const auto& joblet = GetJoblet(allocationId);

    bool needLaunchSpeculativeJob = [&] {
        switch (Spec_->TestingOperationOptions->TestingSpeculativeLaunchMode) {
            case ETestingSpeculativeLaunchMode::None:
                return false;
            case ETestingSpeculativeLaunchMode::Once:
                return joblet->JobIndex == 0;
            case ETestingSpeculativeLaunchMode::Always:
                return !joblet->CompetitionType;
            default:
                YT_ABORT();
        }
    }();

    if (needLaunchSpeculativeJob) {
        task.TryRegisterSpeculativeJob(joblet);
    }
}

THashSet<TRichYPath> TOperationControllerBase::GetAllUniqueLayerPaths(
    const NYT::NScheduler::TUserJobSpecPtr& userJobSpec) const
{
    // User can order several identical layers.
    THashSet<TRichYPath> allLayersFromJobSpec;
    for (const auto& [_, volume] : userJobSpec->Volumes) {
        for (const auto& layer : volume->Layers) {
            allLayersFromJobSpec.insert(layer->Path);
        }
    }
    return allLayersFromJobSpec;
}

const TThrottlerManagerPtr& TOperationControllerBase::GetChunkLocationThrottlerManager() const
{
    return Host_->GetChunkLocationThrottlerManager();
}

void TOperationControllerBase::MaybeCancel(ECancelationStage cancelationStage)
{
    if (Spec_->TestingOperationOptions->CancelationStage &&
        cancelationStage == *Spec_->TestingOperationOptions->CancelationStage)
    {
        YT_TLOG_INFO("Making test operation failure")
            .With("CancelationStage", cancelationStage);
        GetInvoker()->Invoke(BIND(
            &TOperationControllerBase::DoFailOperation,
            MakeWeak(this),
            TError("Test operation failure"),
            /*flush*/ false,
            /*abortAllJoblets*/ false));
        YT_TLOG_INFO("Making test cancelation")
            .With("CancelationStage", cancelationStage);
        Cancel();
    }
}

const NChunkClient::TMediumDirectoryPtr& TOperationControllerBase::GetMediumDirectory() const
{
    return MediumDirectory_;
}

TJobSplitterConfigPtr TOperationControllerBase::GetJobSplitterConfigTemplate() const
{
    auto config = CloneYsonStruct(Options_->JobSplitter);

    if (!Spec_->EnableJobSplitting || !Config_->EnableJobSplitting) {
        config->EnableJobSplitting = false;
    }

    const auto& specConfig = Spec_->JobSplitter;

    if (specConfig->MinJobTime) {
        config->MinJobTime = *(specConfig->MinJobTime);
    }
    if (specConfig->MinTotalDataWeight) {
        config->MinTotalDataWeight = *(specConfig->MinTotalDataWeight);
    }
    if (specConfig->ExecToPrepareTimeRatio) {
        config->ExecToPrepareTimeRatio = *(specConfig->ExecToPrepareTimeRatio);
    }
    if (specConfig->NoProgressJobTimeToAveragePrepareTimeRatio) {
        config->NoProgressJobTimeToAveragePrepareTimeRatio = *(specConfig->NoProgressJobTimeToAveragePrepareTimeRatio);
    }

    if (specConfig->MaxJobsPerSplit) {
        config->MaxJobsPerSplit = *(specConfig->MaxJobsPerSplit);
    }
    if (specConfig->MaxInputTableCount) {
        config->MaxInputTableCount = *(specConfig->MaxInputTableCount);
    }

    if (specConfig->ResidualJobFactor) {
        config->ResidualJobFactor = *(specConfig->ResidualJobFactor);
    }
    if (specConfig->ResidualJobCountMinThreshold) {
        config->ResidualJobCountMinThreshold = *(specConfig->ResidualJobCountMinThreshold);
    }

    if (!specConfig->EnableJobSplitting) {
        config->EnableJobSplitting = false;
    }
    if (!specConfig->EnableJobSpeculation) {
        config->EnableJobSpeculation = false;
    }

    // It should be checked after update of config->MaxInputTableCount.
    if (std::ssize(InputManager_->GetInputTables()) > config->MaxInputTableCount) {
        config->EnableJobSplitting = false;
    }

    return config;
}

const TInputTablePtr& TOperationControllerBase::GetInputTable(int tableIndex) const
{
    return InputManager_->GetInputTables()[tableIndex];
}

const TOutputTablePtr& TOperationControllerBase::GetOutputTable(int tableIndex) const
{
    return OutputTables_[tableIndex];
}

int TOperationControllerBase::GetOutputTableCount() const
{
    return std::ssize(OutputTables_);
}

std::vector<TTaskPtr> TOperationControllerBase::GetTopologicallyOrderedTasks() const
{
    THashMap<TDataFlowGraph::TVertexDescriptor, int> vertexDescriptorToIndex;
    auto topologicalOrdering = DataFlowGraph_->GetTopologicalOrdering();
    for (const auto& [index, descriptor]: SEnumerate(topologicalOrdering)) {
        YT_VERIFY(vertexDescriptorToIndex.emplace(descriptor, index).second);
    }

    std::vector<std::pair<int, TTaskPtr>> tasksWithIndices;
    tasksWithIndices.reserve(Tasks_.size());
    for (const auto& task : Tasks_) {
        for (const auto& vertex : task->GetAllVertexDescriptors()) {
            auto iterator = vertexDescriptorToIndex.find(vertex);
            if (iterator != vertexDescriptorToIndex.end()) {
                tasksWithIndices.emplace_back(iterator->second, task);
                break;
            }
        }
    }
    std::ranges::sort(tasksWithIndices);

    std::vector<TTaskPtr> tasks;
    tasks.reserve(tasksWithIndices.size());
    std::ranges::move(
        tasksWithIndices | std::views::elements<1>,
        std::back_inserter(tasks));
    return tasks;
}

void TOperationControllerBase::AccountExternalScheduleAllocationFailures() const
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(CancelableInvokerPool_);

    for (const auto& reason : TEnumTraits<EScheduleFailReason>::GetDomainValues()) {
        auto count = ExternalScheduleAllocationFailureCounts_[reason].exchange(0);
        ScheduleAllocationStatistics_->Failed()[reason] += count;
    }
}

void TOperationControllerBase::UpdatePeakMemoryUsage()
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(CancelableInvokerPool_);

    auto memoryUsage = GetMemoryUsage();

    PeakMemoryUsage_ = std::max(memoryUsage, PeakMemoryUsage_);
}

void TOperationControllerBase::OnMemoryLimitExceeded(const TError& error)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    MemoryLimitExceeded_ = true;

    GetInvoker()->Invoke(BIND(
        &TOperationControllerBase::DoFailOperation,
        MakeWeak(this),
        error,
        /*flush*/ true,
        /*abortAllJoblets*/ true));
}

bool TOperationControllerBase::IsMemoryLimitExceeded() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return MemoryLimitExceeded_;
}

void TOperationControllerBase::ReportJobCookieToArchive(const TJobletPtr& joblet) const
{
    HandleJobReport(joblet, TControllerJobReport()
        .JobCookie(joblet->OutputCookie));
}

void TOperationControllerBase::ReportJobCollectiveInfo(const TJobletPtr& joblet) const
{
    if (!joblet->CollectiveInfo) {
        return;
    }
    HandleJobReport(joblet, TControllerJobReport()
        .CollectiveMemberRank(joblet->CollectiveInfo.Rank)
        .CollectiveId(joblet->CollectiveInfo.CollectiveId));
}

void TOperationControllerBase::ReportControllerStateToArchive(const TJobletPtr& joblet, EJobState state) const
{
    HandleJobReport(joblet, TControllerJobReport()
        .ControllerState(state));
}

void TOperationControllerBase::ReportStartTimeToArchive(const TJobletPtr& joblet) const
{
    HandleJobReport(joblet, TControllerJobReport()
        .StartTime(joblet->StartTime));
}

void TOperationControllerBase::ReportFinishTimeToArchive(const TJobletPtr& joblet) const
{
    HandleJobReport(joblet, TControllerJobReport()
        .FinishTime(joblet->FinishTime));
}

void TOperationControllerBase::ReportErrorToArchive(const TJobletPtr& joblet, const std::optional<TError>& error) const
{
    if (error) {
        HandleJobReport(joblet, TControllerJobReport()
            .Error(*error));
    }
}

void TOperationControllerBase::SendRunningAllocationTimeStatisticsUpdates()
{
    YT_ASSERT_INVOKER_AFFINITY(GetCancelableInvoker(EOperationControllerQueue::JobEvents));

    std::vector<TAgentToSchedulerRunningAllocationStatistics> runningAllocationTimeStatisticsUpdates;
    runningAllocationTimeStatisticsUpdates.reserve(std::size(RunningAllocationPreemptibleProgressStartTimes_));

    for (auto [allocationId, preemptibleProgressStartTime] : RunningAllocationPreemptibleProgressStartTimes_) {
        runningAllocationTimeStatisticsUpdates.push_back({
            .AllocationId = allocationId,
            .PreemptibleProgressStartTime = preemptibleProgressStartTime});
    }

    if (std::empty(runningAllocationTimeStatisticsUpdates)) {
        YT_TLOG_DEBUG("No running allocation statistics received since last sending");
        return;
    }

    YT_TLOG_DEBUG("Send running allocation statistics updates")
        .With("UpdateCount", std::size(runningAllocationTimeStatisticsUpdates));

    Host_->UpdateRunningAllocationsStatistics(std::move(runningAllocationTimeStatisticsUpdates));
    RunningAllocationPreemptibleProgressStartTimes_.clear();
}

void TOperationControllerBase::RemoveRemainingJobsOnOperationFinished()
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(CancelableInvokerPool_);

    EAbortReason jobAbortReason = [this] {
        auto operationControllerState = State_.load();

        switch (operationControllerState) {
            case EControllerState::Aborted:
                return EAbortReason::OperationAborted;
            case EControllerState::Completed:
                return EAbortReason::OperationCompleted;
            case EControllerState::Failed:
                return EAbortReason::OperationFailed;
            default:
                YT_TLOG_DEBUG("Operation controller is not in finished state")
                    .With("State", operationControllerState);
                return EAbortReason::OperationFailed;
        }
    }();

    // NB(pogorelov): We should not abort jobs honestly when operation is failed because invariants may be violated.
    // Also there is no meaning to abort jobs honestly when operation is finished.
    AbortAllJoblets(jobAbortReason, /*honestly*/ false);

    auto headCookie = CompletedJobIdsReleaseQueue_.Checkpoint();
    YT_TLOG_INFO("Releasing jobs on controller finish")
        .With("HeadCookie", headCookie);
    auto jobIdsToRelease = CompletedJobIdsReleaseQueue_.Release();
    ReleaseJobs(jobIdsToRelease);
}

void TOperationControllerBase::OnOperationReady(bool suspended)
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(InvokerPool_);

    DebugTablesReady_ = true;

    std::vector<TStartedAllocationInfo> revivedAllocations;
    revivedAllocations.reserve(size(AllocationMap_));

    for (const auto& [allocationId, allocation] : AllocationMap_) {
        TStartedAllocationInfo revivedAllocationInfo{
            .AllocationId = allocationId,
            .NodeAddress = NNodeTrackerClient::GetDefaultAddress(allocation.Joblet->NodeDescriptor.Addresses),
        };

        if (allocation.Joblet) {
            revivedAllocationInfo.StartedJobInfo = TStartedJobInfo{
                .JobId = allocation.Joblet->JobId,
            };

            GetJobProfiler()->ProfileRevivedJob(*allocation.Joblet);
        }

        revivedAllocations.push_back(std::move(revivedAllocationInfo));
    }

    YT_TLOG_DEBUG("Registering revived allocations and jobs in job tracker")
        .With("AllocationCount", std::size(revivedAllocations));

    Host_->Revive(std::move(revivedAllocations), suspended);
}

void TOperationControllerBase::OnOperationRevived()
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(InvokerPool_);
    for (auto& task : Tasks_) {
        task->OnOperationRevived();
    }
}

void TOperationControllerBase::BuildControllerInfoYson(TFluentMap fluent) const
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(InvokerPool_);

    std::set<TClusterName> networkBandwidthAvailability;
    if (Spec_->UseClusterThrottlers) {
        for (const auto& task : GetTasks()) {
            auto availability = task->GetClusterToNetworkBandwidthAvailability();
            for (const auto& [cluster, isAvailable] : availability) {
                // Do not overwrite false by true from another task. We need only false values here any way.
                if (isAvailable) {
                    continue;
                }
                networkBandwidthAvailability.insert(cluster);
            }
        }
    }

    fluent
        .Item("network_bandwidth_availability")
            .DoMapFor(networkBandwidthAvailability, [] (TFluentMap fluent, const TClusterName& clusterName) {
                fluent.Item(*clusterName.Underlying()).Value(false);
            });
}

bool TOperationControllerBase::ShouldProcessJobEvents() const
{
    return State_ == EControllerState::Running || State_ == EControllerState::Failing;
}

void TOperationControllerBase::InterruptJob(TJobId jobId, EInterruptionReason interruptionReason, TDuration timeout)
{
    Host_->InterruptJob(jobId, interruptionReason, timeout);
}

std::unique_ptr<TAbortedJobSummary> TOperationControllerBase::RegisterOutputChunkReplicas(
    const TJobSummary& jobSummary,
    const NChunkClient::NProto::TChunkSpec& chunkSpec)
{
    YT_ASSERT_INVOKER_POOL_AFFINITY(CancelableInvokerPool_);

    const auto& globalNodeDirectory = Host_->GetNodeDirectory();

    for (const auto& replica : GetReplicasFromChunkSpec(chunkSpec)) {
        auto nodeId = replica.GetNodeId();
        if (OutputNodeDirectory_->FindDescriptor(nodeId)) {
            continue;
        }

        const auto* descriptor = globalNodeDirectory->FindDescriptor(nodeId);
        if (!descriptor) {
            YT_TLOG_DEBUG("Job is considered aborted since its output contains unresolved node id")
                .With("JobId", jobSummary.Id)
                .With("NodeId", nodeId);
            return CreateAbortedJobSummary(
                jobSummary,
                EAbortReason::UnresolvedNodeId,
                TError("Job output contains unresolved node id")
                    .With("node_id", nodeId));
        }

        OutputNodeDirectory_->AddDescriptor(nodeId, *descriptor);
    }

    return nullptr;
}

PHOENIX_DEFINE_TYPE(TOperationControllerBase);
PHOENIX_DEFINE_TYPE(TOperationControllerBase::TLivePreviewChunkDescriptor);
PHOENIX_DEFINE_TYPE(TOperationControllerBase::TResourceUsageLeaseInfo);

////////////////////////////////////////////////////////////////////////////////

TOperationControllerBase::TCachedYsonCallback::TCachedYsonCallback(TDuration period, TCallback callback)
    : UpdatePeriod_(period)
    , Callback_(std::move(callback))
{ }

const NYson::TYsonString& TOperationControllerBase::TCachedYsonCallback::GetValue()
{
    auto now = GetInstant();
    if (UpdateTime_ + UpdatePeriod_ < now) {
        Value_ = Callback_();
        UpdateTime_ = now;
    }
    return Value_;
}

void TOperationControllerBase::TCachedYsonCallback::Flush()
{
    UpdateTime_ = TInstant::Zero();
}

////////////////////////////////////////////////////////////////////////////////

int TOperationControllerBase::GetYsonNestingLevelLimit() const
{
    return Host_
        ->GetClient()
        ->GetNativeConnection()
        ->GetConfig()
        ->CypressWriteYsonNestingLevelLimit;
}

template <typename T>
TYsonString TOperationControllerBase::ConvertToYsonStringNestingLimited(const T& value) const
{
    return NYson::ConvertToYsonStringNestingLimited(value, GetYsonNestingLevelLimit());
}

i64 TOperationControllerBase::GetFastIntermediateMediumLimit() const
{
    return FastIntermediateMediumLimit_;
}

bool TOperationControllerBase::IsFastIntermediateMediumEnabled() const
{
    return Spec_->IntermediateDataAccount == NSecurityClient::IntermediateAccountName &&
        GetFastIntermediateMediumLimit() > 0;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NControllerAgent::NControllers
