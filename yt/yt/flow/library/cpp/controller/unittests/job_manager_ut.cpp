#include <yt/yt/flow/library/cpp/common/unittests/mock/resource.h>
#include <yt/yt/flow/library/cpp/common/unittests/mock/state.h>

#include <yt/yt/core/test_framework/framework.h>
#include <yt/yt/flow/library/cpp/common/unittests/mock/time_provider.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/resource.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/watermark_history.h>
#include <yt/yt/flow/library/cpp/computation/controller_base.h>
#include <yt/yt/flow/library/cpp/computation/transform_computation.h>
#include <yt/yt/flow/library/cpp/connectors/random/source.h>
#include <yt/yt/flow/library/cpp/controller/config.h>
#include <yt/yt/flow/library/cpp/controller/job_balancer.h>
#include <yt/yt/flow/library/cpp/controller/job_balancer_common.h>
#include <yt/yt/flow/library/cpp/controller/job_manager.h>
#include <yt/yt/flow/library/cpp/controller/resource_instances.h>
#include <yt/yt/flow/library/cpp/controller/window_status.h>

#include <yt/yt/flow/library/cpp/partitioning/partitioning_coordinator.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/flow/library/cpp/client/public.h>

#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/actions/invoker_detail.h>
#include <yt/yt/core/actions/invoker_util.h>

#include <yt/yt/core/concurrency/fair_share_thread_pool.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <util/system/type_name.h>

#include <array>
#include <atomic>
#include <cmath>
#include <functional>
#include <initializer_list>
#include <tuple>

namespace NYT::NFlow::NController {
namespace {

using NYT::ToProto;

constexpr TDuration MaxBalanceWait = TDuration::Seconds(10);
constexpr TDuration MinBalanceStep = TDuration::MilliSeconds(100);
constexpr int MaxThreads = 50;

////////////////////////////////////////////////////////////////////////////////

//! Test helper: the per-resource even-load thresholds entry, created on first use.
static TEvenLoadThresholdsPtr GetOrInsertEvenLoadThresholds(const TDynamicJobManagerSpecPtr& spec, EBalanceResource resource)
{
    auto& entry = spec->RebalanceEvenLoadThresholds[resource];
    if (!entry) {
        entry = New<TEvenLoadThresholds>();
    }
    return entry;
}

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TSimpleComputation)

struct TSimpleComputation
    : public TTransformComputation
{
    using TTransformComputation::TTransformComputation;

    std::vector<TMessage> DoTransform(const std::vector<TMessage>& /*messages*/)
    {
        return {};
    }
};

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TSimpleResource);

// Minimal registered resource: the job manager instantiates a resource controller for every
// resource in the spec, so the specs built by these tests must name a registered class.
class TSimpleResource
    : public TResourceMockBase
{
public:
    static TWeakPtr<TSimpleResource> LastCreated;

    TSimpleResource(TResourceContextPtr /*context*/, TDynamicResourceContextPtr /*dynamicContext*/)
    {
        LastCreated = MakeWeak(this);
    }

    TFuture<void> Load(const THashMap<TResourceId, IResourcePtr>& /*dependencies*/) override
    {
        return OKFuture;
    }

    TResourceRevisionState GetRevisionState() const override
    {
        return {};
    }

    NYTree::TYsonStructPtr GetParametersBase() const final
    {
        return nullptr;
    }

    NYTree::TYsonStructPtr GetDynamicParametersBase() const final
    {
        return nullptr;
    }
};

TWeakPtr<TSimpleResource> TSimpleResource::LastCreated;

DEFINE_REFCOUNTED_TYPE(TSimpleResource);

YT_FLOW_DEFINE_RESOURCE(TSimpleResource);

static TResourceSpecPtr MakeSimpleResourceSpec()
{
    auto spec = New<TResourceSpec>();
    spec->ResourceClassName = TypeName<TSimpleResource>();
    return spec;
}

class TCapturingResourceController
    : public TNullResourceController
{
public:
    static THashMap<std::string, TWorkerStatusPtr> WorkerStatuses;
    static std::optional<i64> PublishedRevisionId;
    static TFuture<void> Discovery;
    static std::optional<std::string> TargetSpec;
    static i64 TargetRevisionId;

    static TWeakPtr<TCapturingResourceController> LastCreated;
    static THashMap<TResourceId, TWeakPtr<TCapturingResourceController>> Created;

    TCapturingResourceController(
        TResourceControllerContextPtr context,
        TDynamicResourceControllerContextPtr dynamicContext)
        : TNullResourceController(context, std::move(dynamicContext))
    {
        LastCreated = MakeWeak(this);
        Created[context->ResourceId] = MakeWeak(this);
    }

    void Init(IInitContextPtr /*initContext*/) override
    { }

    TFuture<void> GetPreparingFuture() override
    {
        return Discovery;
    }

    TResourceRevisionPtr BuildTargetRevision() override
    {
        auto result = Discovery.TryGet();
        THROW_ERROR_EXCEPTION_UNLESS(result, "Resource discovery is pending");
        result->ThrowOnError();
        if (!TargetSpec) {
            return nullptr;
        }
        auto revision = New<TResourceRevision>();
        revision->RevisionId = TargetRevisionId;
        revision->Spec = NYTree::ConvertToNode(*TargetSpec);
        return revision;
    }

    void CollectStatuses(
        const THashMap<std::string, TWorkerStatusPtr>& workerStatuses,
        const TWorkerResourceStatusPtr& /*controllerStatus*/,
        std::optional<i64> publishedRevisionId) override
    {
        WorkerStatuses = workerStatuses;
        PublishedRevisionId = publishedRevisionId;
    }

    NYTree::IMapNodePtr GetView() override
    {
        return nullptr;
    }

    static void Reset()
    {
        WorkerStatuses.clear();
        PublishedRevisionId.reset();
        Discovery = OKFuture;
        TargetSpec = "target";
        TargetRevisionId = 123;
    }

protected:
    TParametersPtr GetParametersBase() const override
    {
        return nullptr;
    }

    TDynamicParametersPtr GetDynamicParametersBase() const override
    {
        return nullptr;
    }
};

TWeakPtr<TCapturingResourceController> TCapturingResourceController::LastCreated;
THashMap<TResourceId, TWeakPtr<TCapturingResourceController>> TCapturingResourceController::Created;
THashMap<std::string, TWorkerStatusPtr> TCapturingResourceController::WorkerStatuses;
std::optional<i64> TCapturingResourceController::PublishedRevisionId;
TFuture<void> TCapturingResourceController::Discovery;
std::optional<std::string> TCapturingResourceController::TargetSpec;
i64 TCapturingResourceController::TargetRevisionId = 123;

class TCapturingResource
    : public TSimpleResource
{
public:
    using TController = TCapturingResourceController;
    using TSimpleResource::TSimpleResource;
};

YT_FLOW_DEFINE_RESOURCE(TCapturingResource);

static TResourceSpecPtr MakeCapturingResourceSpec()
{
    auto spec = New<TResourceSpec>();
    spec->ResourceClassName = TypeName<TCapturingResource>();
    return spec;
}

DEFINE_REFCOUNTED_TYPE(TSimpleComputation);

YT_FLOW_DEFINE_COMPUTATION(TSimpleComputation);

////////////////////////////////////////////////////////////////////////////////

class TFailingFutureSourceController
    : public TRandomSourceController
{
public:
    using TRandomSourceController::TRandomSourceController;

    inline static TWeakPtr<TFailingFutureSourceController> LastInitialized;
    bool FailListing = false;
    TErrorOr<TFutureStreamInflight> FutureInflight = TError("Injected source progress failure");

    void Init(IInitContextPtr context) override
    {
        TRandomSourceController::Init(std::move(context));
        LastInitialized = MakeWeak(this);
    }

    std::optional<TSourceObservation> ObservePartitions(const THashSet<TKey>& ownedKeys) override
    {
        THROW_ERROR_EXCEPTION_IF(FailListing, "Injected source listing failure");
        return TRandomSourceController::ObservePartitions(ownedKeys);
    }

    std::optional<TFutureStreamInflight> GetFutureInflight() override
    {
        return FutureInflight.ValueOrThrow();
    }
};

class TFailingFutureSource
    : public TRandomSource
{
public:
    using TRandomSource::TRandomSource;
    using TSourceController = TFailingFutureSourceController;
};

YT_FLOW_DEFINE_SOURCE(TFailingFutureSource);

////////////////////////////////////////////////////////////////////////////////

//! Fake storage handler. Enough for this test since there's no recovery after restart.
class TStorageHandler : public TPersistedStateStorageHandlerBase<std::string>
{
public:
    using TStorageRow = typename TPersistedStateStorageHandlerBase<std::string>::TStorageRow;

    void Select(TSequenceId, std::vector<TStorageRow>&) override
    { }

    void Execute(std::vector<TStorageRow>&&, const std::vector<TSequenceId>&, bool, const std::vector<TPersistedStateCommitContext*>&) override
    { }
};

////////////////////////////////////////////////////////////////////////////////

struct TComputationDescription
{
    struct TDeviatingPartitionDescription
    {
        int Count;
        double Factor;
    };

    int PartitionCount{};
    std::vector<TDeviatingPartitionDescription> DeviatingPartitions;
    TWorkerGroupId WorkerGroup;
    int Tag{};
};

struct TWorkerGroupDescription
{
    int WorkerCount{};
    std::vector<TWorkerGroupId> Groups;
};

////////////////////////////////////////////////////////////////////////////////

template <class TComputation>
TComputationSpecPtr CreateGenericComputationSpec(const TWorkerGroupId& workerGroup = {})
{
    auto spec = New<TComputationSpec>();
    spec->ComputationClassName = TypeName<TComputation>();
    spec->GroupBySchema = New<NTableClient::TTableSchema>(std::vector<NTableClient::TColumnSchema>{
        NTableClient::TColumnSchema("hash", NTableClient::EValueType::Uint64).SetRequired(true)});
    spec->InputStreamIds.insert("input");
    spec->WorkerGroup = workerGroup;
    return spec;
}

////////////////////////////////////////////////////////////////////////////////

class TJobManagerTest
    : public ::testing::Test
{
public:
    TIntrusivePtr<TStorageHandler> StorageHandler = New<TStorageHandler>();
    TPersistedStateControlPtr<std::string> PersistedControl;
    TFlowViewPtr FlowView;
    IJobManagerPtr JobManager;
    TJobManagerContextPtr JobManagerContext;
    IStatusProfilerPtr StatusProfiler;
    NConcurrency::IFairShareThreadPoolPtr ThreadPool;

    void Prepare(const TPipelineSpecPtr& spec, const TDynamicPipelineSpecPtr& dynamicSpec)
    {
        FlowView->CurrentSpec->TrySetValue(spec, TestVersionProvider());
        FlowView->CurrentDynamicSpec->TrySetValue(dynamicSpec, TestVersionProvider());
        FlowView->State->ExecutionSpec->PipelineSpec->TrySetValue(spec, TestVersionProvider());
        FlowView->State->ExecutionSpec->DynamicPipelineSpec->TrySetValue(dynamicSpec, TestVersionProvider());
        FlowView->State->ExecutionSpec->ExtendedPipelineSpec->TrySetValue(BuildExtendedPipelineSpec(spec), TestVersionProvider());
        JobManagerContext = New<TJobManagerContext>();
        ThreadPool = NConcurrency::CreateFairShareThreadPool(MaxThreads, "Balancer");
        JobManagerContext->Invoker = ThreadPool->GetInvoker("Balancer");
        JobManagerContext->MainCycleInvoker = GetCurrentInvoker();
        JobManagerContext->PipelinePath = NYPath::TRichYPath::Parse("<cluster=pipeline_cluster>//pipeline/path");
        JobManagerContext->TimeProvider = New<TFakeTimeProvider>();
        JobManagerContext->VersionProvider = TestVersionProvider();
        StatusProfiler = CreateSyncStatusProfiler();
        JobManagerContext->StatusProfiler = StatusProfiler;
        JobManager = CreateJobManager(JobManagerContext, spec, dynamicSpec, FlowView->State->JobManagerState, /*authenticator*/ nullptr);
    }

    TWindowProgressResult MakeWindowProgress() const
    {
        const auto& execution = FlowView->State->ExecutionSpec;
        TWindowProgressResult result;
        result.InputSystemWatermark = ZeroSystemTimestamp;
        for (const auto& [computationId, spec] : execution->ExtendedPipelineSpec->GetValue()->Computations) {
            for (const auto& streamId : spec->AllStreamIds) {
                auto& status = result.Streams[computationId][streamId] = New<TStreamStatus>();
                status->Progress->Epoch = execution->GetEpoch();
                status->Progress->State = EStreamState::Completed;
            }
        }
        return result;
    }

    void SetUp() override
    {
        TCapturingResourceController::Reset();
        Reset();
    }

    void Reset()
    {
        FlowView = New<TFlowView>();
        PersistedControl = New<TPersistedStateControl<std::string>>(StorageHandler);
        FlowView->State->AttachToControl(PersistedControl);
        PersistedControl->Recover();
        JobManager = nullptr;
    }
};

////////////////////////////////////////////////////////////////////////////////

template <class TMap>
std::vector<typename TMap::mapped_type> MapValues(const TMap& map)
{
    std::vector<typename TMap::mapped_type> values;
    values.reserve(map.size());
    for (const auto& [key, value] : map) {
        values.push_back(value);
    }
    return values;
}

TEST_F(TJobManagerTest, LocalResourceStopsComputationControllerWithoutRetainingIt)
{
    auto spec = New<TPipelineSpec>();
    spec->Resources[TResourceId("resource")] = MakeSimpleResourceSpec();
    auto computation = CreateGenericComputationSpec<TSimpleComputation>();
    auto requirement = New<TResourceDescription>();
    requirement->Controller = true;
    computation->RequiredResourceIds[TResourceId("resource")] = requirement;
    spec->Computations[TComputationId("computation")] = computation;
    spec->Streams[TStreamId("input")] = New<TStreamSpec>();
    Prepare(spec, New<TDynamicPipelineSpec>());
    auto resource = TSimpleResource::LastCreated.Lock();
    IControllerLifecyclePtr controller = GetOrCrash(JobManager->GetComputationControllers(), TComputationId("computation"));
    ASSERT_TRUE(resource);
    EXPECT_FALSE(JobManager->GetStatus());
    resource->Stop(TError(TErrorCode(12345), "Fatal local resource failure"));
    ASSERT_TRUE(controller->GetStatus());
    EXPECT_TRUE(controller->GetStatus().value().FindMatching(TErrorCode(12345)));
    ASSERT_TRUE(JobManager->GetStatus());
    EXPECT_THROW_WITH_SUBSTRING(JobManager->GetStatus()->ThrowOnError(), "Fatal local resource failure");
    auto weakController = MakeWeak(controller);
    controller.Reset();
    JobManager.Reset();
    EXPECT_TRUE(weakController.IsExpired());
}

TEST_F(TJobManagerTest, GetStatusReportsStoppedComputationController)
{
    auto spec = New<TPipelineSpec>();
    spec->Computations[TComputationId("computation")] = CreateGenericComputationSpec<TSimpleComputation>();
    spec->Streams[TStreamId("input")] = New<TStreamSpec>();
    Prepare(spec, New<TDynamicPipelineSpec>());
    auto controller = GetOrCrash(JobManager->GetComputationControllers(), TComputationId("computation"));
    EXPECT_FALSE(controller->GetStatus());

    controller->Stop(TError(TErrorCode(12345), "Fatal computation controller failure"));
    controller->Stop();

    auto error = controller->GetStatus();
    ASSERT_TRUE(error);
    EXPECT_TRUE(error->FindMatching(TErrorCode(12345)));
    ASSERT_TRUE(JobManager->GetStatus());
    EXPECT_THROW_WITH_SUBSTRING(JobManager->GetStatus()->ThrowOnError(), "Fatal computation controller failure");
}

TEST_F(TJobManagerTest, ComputationControllerReconfigureContainsFailure)
{
    auto spec = New<TPipelineSpec>();
    spec->Computations[TComputationId("computation")] = CreateGenericComputationSpec<TSimpleComputation>();
    spec->Streams[TStreamId("input")] = New<TStreamSpec>();
    Prepare(spec, New<TDynamicPipelineSpec>());
    auto controller = GetOrCrash(JobManager->GetComputationControllers(), TComputationId("computation"));
    int reconfigureCount = 0;
    controller->SubscribeReconfigured(BIND([&] (const TDynamicComputationControllerContextPtr&) {
        ++reconfigureCount;
        THROW_ERROR_EXCEPTION(TErrorCode(12344 + reconfigureCount), "Fatal computation controller reconfiguration");
    }));
    EXPECT_NO_THROW(JobManager->Reconfigure(New<TDynamicPipelineSpec>()));
    ASSERT_TRUE(JobManager->GetStatus());
    EXPECT_THROW_WITH_SUBSTRING(JobManager->GetStatus()->ThrowOnError(), "Fatal computation controller reconfiguration");
    auto dynamicContext = New<TDynamicComputationControllerContext>();
    dynamicContext->DynamicComputationSpec = New<TDynamicComputationSpec>();
    EXPECT_NO_THROW(controller->Reconfigure(dynamicContext));
    EXPECT_EQ(reconfigureCount, 2);
    EXPECT_TRUE(controller->GetStatus().value().FindMatching(TErrorCode(12345)));
}

TEST_F(TJobManagerTest, GetStatusReportsStoppedResourceController)
{
    auto spec = New<TPipelineSpec>();
    spec->Resources[TResourceId("resource")] = MakeCapturingResourceSpec();
    Prepare(spec, New<TDynamicPipelineSpec>());
    EXPECT_FALSE(JobManager->GetStatus());
    auto controller = TCapturingResourceController::LastCreated.Lock();
    ASSERT_TRUE(controller);
    controller->Stop(TError(TErrorCode(12345), "Fatal resource controller failure"));
    controller->Stop(TError(TErrorCode(12346), "Later failure"));
    ASSERT_TRUE(JobManager->GetStatus());
    EXPECT_THROW_WITH_SUBSTRING(JobManager->GetStatus()->ThrowOnError(), "Fatal resource controller failure");
    ASSERT_TRUE(controller->GetStatus());
    EXPECT_TRUE(controller->GetStatus().value().FindMatching(TErrorCode(12345)));
    EXPECT_FALSE(controller->GetStatus().value().FindMatching(TErrorCode(12346)));
}

TEST_F(TJobManagerTest, ResourceControllerReconfigureContainsFailure)
{
    auto spec = New<TPipelineSpec>();
    spec->Resources[TResourceId("resource")] = MakeCapturingResourceSpec();
    Prepare(spec, New<TDynamicPipelineSpec>());
    auto controller = TCapturingResourceController::LastCreated.Lock();
    controller->SubscribeReconfigured(BIND([] (const TDynamicResourceControllerContextPtr&) {
        THROW_ERROR_EXCEPTION("Fatal controller reconfiguration");
    }));
    auto dynamicSpec = New<TDynamicPipelineSpec>();
    dynamicSpec->Resources[TResourceId("resource")] = New<TDynamicResourceSpec>();
    dynamicSpec->Resources[TResourceId("resource")]->FileProviderDiscoverPeriod = TDuration::Seconds(42);
    EXPECT_NO_THROW(JobManager->Reconfigure(dynamicSpec));
    ASSERT_TRUE(JobManager->GetStatus());
    EXPECT_THROW_WITH_SUBSTRING(JobManager->GetStatus()->ThrowOnError(), "Fatal controller reconfiguration");
}

TEST_F(TJobManagerTest, ResourceControllerDependenciesDoNotRetainConsumers)
{
    auto spec = New<TPipelineSpec>();
    spec->Resources[TResourceId("root")] = MakeCapturingResourceSpec();
    spec->Resources[TResourceId("child")] = MakeCapturingResourceSpec();
    GetOrCrash(spec->Resources, TResourceId("child"))->Dependencies[TResourceId("root")] = New<TResourceDescription>();
    Prepare(spec, New<TDynamicPipelineSpec>());
    auto root = GetOrCrash(TCapturingResourceController::Created, TResourceId("root")).Lock();
    auto child = GetOrCrash(TCapturingResourceController::Created, TResourceId("child")).Lock();
    ASSERT_TRUE(root);
    ASSERT_TRUE(child);
    root->Stop(TError(TErrorCode(12345), "Parent controller failure"));
    ASSERT_TRUE(child->GetStatus());
    EXPECT_TRUE(child->GetStatus().value().FindMatching(TErrorCode(12345)));
    auto weakChild = MakeWeak(child);
    child.Reset();
    JobManager.Reset();
    EXPECT_TRUE(weakChild.IsExpired());
}

TEST_F(TJobManagerTest, ReportsAndClearsInsufficientWorkers)
{
    auto spec = New<TPipelineSpec>();
    spec->Computations["computation"] = CreateGenericComputationSpec<TSimpleComputation>();
    auto dynamicSpec = New<TDynamicPipelineSpec>();
    dynamicSpec->JobManager->MinimumWorkerCount = 2;
    Prepare(spec, dynamicSpec);

    auto addWorker = [&] (const std::string& address) {
        auto worker = New<NFlow::TWorker>();
        worker->RpcAddress = address;
        FlowView->State->Workers[address] = std::move(worker);
    };
    auto distributeJobs = [&] {
        FlowView->State->StartMutation();
        JobManager->DistributeJobs(FlowView);
        FlowView->State->CommitMutation();
    };

    addWorker("worker-0");
    distributeJobs();

    auto errors = StatusProfiler->GetStatus().Errors;
    ASSERT_EQ(errors.size(), 1u);
    ASSERT_TRUE(errors.contains("/insufficient_workers/default"));
    EXPECT_EQ(errors.at("/insufficient_workers/default").GetMessage(), "Too few workers (Count: 1, Required: 2)");

    addWorker("worker-1");
    distributeJobs();

    EXPECT_TRUE(StatusProfiler->GetStatus().Errors.empty());
}

TEST_F(TJobManagerTest, MinimumWorkerCountRespectsStartupReadinessAndGroupOverrides)
{
    for (auto balancerType : {EJobBalancerType::CpuAware, EJobBalancerType::Greedy, EJobBalancerType::ResourceQueue}) {
        for (bool useGroupOverride : {false, true}) {
            SCOPED_TRACE(Format("Balancer: %v, GroupOverride: %v", balancerType, useGroupOverride));
            Reset();
            const TWorkerGroupId workerGroup(useGroupOverride ? "group" : "");
            const TResourceId resourceId("always_on");
            auto spec = New<TPipelineSpec>();
            auto resource = MakeSimpleResourceSpec();
            resource->AlwaysOn = true;
            spec->Resources.emplace(resourceId, resource);
            auto computation = CreateGenericComputationSpec<TSimpleComputation>(workerGroup);
            auto description = New<TResourceDescription>();
            description->Controller = false;
            computation->RequiredResourceIds.emplace(resourceId, description);
            spec->Computations.emplace(TComputationId("computation"), computation);
            auto dynamicSpec = New<TDynamicPipelineSpec>();
            auto groupSpec = New<TDynamicJobManagerGroupSpec>();
            groupSpec->MinimumWorkerCount = 3;
            groupSpec->BalancerType = balancerType;
            if (useGroupOverride) {
                dynamicSpec->JobManager->MinimumWorkerCount = 4;
                dynamicSpec->JobManager->BalancerType = balancerType == EJobBalancerType::CpuAware
                    ? EJobBalancerType::Greedy
                    : EJobBalancerType::CpuAware;
                dynamicSpec->JobManager->WorkerGroupOverride.emplace(workerGroup, groupSpec);
            } else {
                dynamicSpec->JobManager->MinimumWorkerCount = groupSpec->MinimumWorkerCount;
                dynamicSpec->JobManager->BalancerType = balancerType;
            }

            Prepare(spec, dynamicSpec);
            FlowView->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Working, TestVersionProvider());
            for (int index = 0; index < 3; ++index) {
                auto worker = New<NFlow::TWorker>();
                worker->RpcAddress = Format("worker-%v", index);
                if (useGroupOverride) {
                    worker->Groups.push_back(workerGroup);
                }

                FlowView->State->Workers.emplace(worker->RpcAddress, worker);
            }

            auto distributeJobs = [&] {
                FlowView->State->StartMutation();
                JobManager->DistributeJobs(FlowView);
                FlowView->State->CommitMutation();
            };

            distributeJobs();
            const auto& layout = FlowView->State->ExecutionSpec->Layout;
            ASSERT_EQ(layout->ResourceInstances.size(), 3u);
            for (const auto& [instanceId, instance] : layout->ResourceInstances) {
                auto status = New<TWorkerStatus>();
                status->WorkerIncarnationId = instance->WorkerIncarnationId;
                auto instanceStatus = New<TWorkerResourceStatus>();
                instanceStatus->ResourceId = resourceId;
                instanceStatus->LoadState = instance->WorkerAddress == "worker-0"
                    ? EResourceLoadState::Loaded
                    : EResourceLoadState::Loading;
                status->ResourceInstanceStatuses.emplace(instanceId, instanceStatus);
                FlowView->Feedback->WorkerStatuses.emplace(instance->WorkerAddress, status);
            }

            distributeJobs();
            const auto errors = StatusProfiler->GetStatus().Errors;
            if (balancerType == EJobBalancerType::CpuAware) {
                ASSERT_EQ(errors.size(), 1u);
                const std::string errorKey = useGroupOverride
                    ? "/insufficient_workers/groups/group"
                    : "/insufficient_workers/default";
                ASSERT_TRUE(errors.contains(errorKey));
                EXPECT_EQ(
                    GetOrCrash(errors, errorKey).GetMessage(),
                    useGroupOverride
                        ? "Too few workers in worker group \"group\" (Count: 1, Required: 3)"
                        : "Too few workers (Count: 1, Required: 3)");
            } else {
                EXPECT_TRUE(errors.empty());
            }

            for (const auto& [_, status] : FlowView->Feedback->WorkerStatuses) {
                for (const auto& [instanceId, instanceStatus] : status->ResourceInstanceStatuses) {
                    instanceStatus->LoadState = EResourceLoadState::Loaded;
                }
            }

            distributeJobs();
            EXPECT_TRUE(StatusProfiler->GetStatus().Errors.empty());
        }
    }
}

TEST_F(TJobManagerTest, PipelineSpecRejectsControllerRequiredNamedFileProviders)
{
    const TResourceId resourceId("file_resource");
    auto spec = New<TPipelineSpec>();
    auto resourceSpec = MakeSimpleResourceSpec();
    resourceSpec->FileProviders[TFileProviderId("file")] = New<TFileProviderSpec>();
    spec->Resources[resourceId] = resourceSpec;

    auto computationSpec = CreateGenericComputationSpec<TSimpleComputation>();
    computationSpec->InputStreamIds.clear();
    computationSpec->RequiredResourceIds[resourceId] = New<TResourceDescription>();
    spec->Computations[TComputationId("computation")] = computationSpec;

    EXPECT_THROW_WITH_SUBSTRING(
        ValidatePipelineSpec(spec, {}),
        "named file providers are worker-only");
}

TEST_F(TJobManagerTest, PipelineSpecRejectsControllerRequiredNamedFileProviderDependency)
{
    const TResourceId parentId("parent");
    const TResourceId fileResourceId("file_resource");
    auto spec = New<TPipelineSpec>();
    auto parentSpec = MakeSimpleResourceSpec();
    parentSpec->Dependencies[fileResourceId] = New<TResourceDescription>();
    spec->Resources[parentId] = parentSpec;
    auto fileResourceSpec = MakeSimpleResourceSpec();
    fileResourceSpec->FileProviders[TFileProviderId("file")] = New<TFileProviderSpec>();
    spec->Resources[fileResourceId] = fileResourceSpec;

    auto computationSpec = CreateGenericComputationSpec<TSimpleComputation>();
    computationSpec->InputStreamIds.clear();
    computationSpec->RequiredResourceIds[parentId] = New<TResourceDescription>();
    spec->Computations[TComputationId("computation")] = computationSpec;

    EXPECT_THROW_WITH_SUBSTRING(
        ValidatePipelineSpec(spec, {}),
        "named file providers are worker-only");
}

TEST_F(TJobManagerTest, ResourceControllerFeedbackIsFencedByWorkerIncarnation)
{
    const TResourceId resourceId("resource");
    auto spec = New<TPipelineSpec>();
    spec->Resources[resourceId] = MakeCapturingResourceSpec();
    Prepare(spec, New<TDynamicPipelineSpec>());
    FlowView->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Working, TestVersionProvider());

    const std::string workerAddress = "worker";
    auto worker = New<NFlow::TWorker>();
    worker->RpcAddress = workerAddress;
    worker->IncarnationId = TIncarnationId(TGuid::Create());
    FlowView->State->Workers[workerAddress] = worker;

    JobManager->UpdateResourceControllers(FlowView);
    const auto target = GetOrCrash(
        FlowView->State->ExecutionSpec->ResourceTargetRevisions->GetValue(),
        resourceId);

    auto resourceStatus = New<TWorkerResourceStatus>();
    resourceStatus->TargetRevisionId = target->RevisionId;
    resourceStatus->ResourceInstanceId = TResourceInstanceId(TGuid::Create());
    auto workerStatus = New<TWorkerStatus>();
    workerStatus->WorkerIncarnationId = TIncarnationId(TGuid::Create());
    workerStatus->ResourceStatuses[resourceId] = resourceStatus;
    FlowView->Feedback->WorkerStatuses[workerAddress] = workerStatus;

    TCapturingResourceController::Reset();
    JobManager->UpdateResourceControllers(FlowView);
    EXPECT_TRUE(TCapturingResourceController::WorkerStatuses.empty());
    EXPECT_EQ(TCapturingResourceController::PublishedRevisionId, target->RevisionId);

    workerStatus->WorkerIncarnationId = worker->IncarnationId;
    JobManager->UpdateResourceControllers(FlowView);
    ASSERT_EQ(TCapturingResourceController::WorkerStatuses.size(), 1u);
    EXPECT_TRUE(TCapturingResourceController::WorkerStatuses.contains(workerAddress));
    const auto& capturedStatus = TCapturingResourceController::WorkerStatuses.at(workerAddress);
    ASSERT_TRUE(capturedStatus->WorkerIncarnationId);
    EXPECT_EQ(*capturedStatus->WorkerIncarnationId, worker->IncarnationId);
    EXPECT_EQ(capturedStatus->ResourceStatuses.at(resourceId), resourceStatus);
}

TEST_F(TJobManagerTest, PublishesControllerRevisionWithoutReassigningId)
{
    const TResourceId resourceId("resource");
    auto spec = New<TPipelineSpec>();
    spec->Resources[resourceId] = MakeCapturingResourceSpec();
    Prepare(spec, New<TDynamicPipelineSpec>());
    FlowView->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Working, TestVersionProvider());
    const auto& targets = FlowView->State->ExecutionSpec->ResourceTargetRevisions;

    JobManager->UpdateResourceControllers(FlowView);
    EXPECT_EQ(GetOrCrash(targets->GetValue(), resourceId)->RevisionId,
        TCapturingResourceController::TargetRevisionId);
    auto version = targets->GetVersion();
    JobManager->UpdateResourceControllers(FlowView);
    EXPECT_EQ(targets->GetVersion(), version);

    ++TCapturingResourceController::TargetRevisionId;
    JobManager->UpdateResourceControllers(FlowView);
    EXPECT_EQ(GetOrCrash(targets->GetValue(), resourceId)->RevisionId,
        TCapturingResourceController::TargetRevisionId);
    EXPECT_GT(targets->GetVersion(), version);
}

TEST_F(TJobManagerTest, CreatesResourceInstancesWhileDiscoveryIsPending)
{
    const TResourceId resourceId("resource");
    auto spec = New<TPipelineSpec>();
    spec->Resources[resourceId] = MakeCapturingResourceSpec();
    auto computation = CreateGenericComputationSpec<TSimpleComputation>();
    auto requirement = New<TResourceDescription>();
    requirement->Controller = false;
    requirement->Worker = true;
    computation->RequiredResourceIds[resourceId] = requirement;
    spec->Computations[TComputationId("computation")] = computation;
    Prepare(spec, New<TDynamicPipelineSpec>());

    auto worker = New<NFlow::TWorker>();
    worker->RpcAddress = "worker";
    worker->IncarnationId = TIncarnationId(TGuid::Create());
    FlowView->State->Workers[worker->RpcAddress] = worker;
    FlowView->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Working, TestVersionProvider());
    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    auto discovery = NewPromise<void>();
    TCapturingResourceController::Discovery = discovery.ToFuture();

    FlowView->State->StartMutation();
    JobManager->UpdateResourceControllers(FlowView);
    JobManager->CheckCompletedPartitions(FlowView);
    EXPECT_EQ(FlowView->State->ExecutionSpec->PipelineState->GetValue(), EPipelineState::Working);
    EXPECT_EQ(layout->ResourceInstances.size(), 1);
    EXPECT_TRUE(FlowView->State->ExecutionSpec->ResourceTargetRevisions->GetValue().empty());
    FlowView->State->CommitMutation();

    discovery.Set();
    FlowView->State->StartMutation();
    JobManager->UpdateResourceControllers(FlowView);
    JobManager->CheckCompletedPartitions(FlowView);
    ASSERT_EQ(layout->ResourceInstances.size(), 1);
    EXPECT_TRUE(FlowView->State->ExecutionSpec->ResourceTargetRevisions->GetValue().contains(resourceId));
    auto instanceId = layout->ResourceInstances.begin()->first;
    FlowView->State->CommitMutation();

    auto nextDiscovery = NewPromise<void>();
    TCapturingResourceController::Discovery = nextDiscovery.ToFuture();
    FlowView->State->StartMutation();
    JobManager->UpdateResourceControllers(FlowView);
    JobManager->CheckCompletedPartitions(FlowView);
    EXPECT_EQ(layout->ResourceInstances.size(), 1);
    EXPECT_TRUE(layout->ResourceInstances.contains(instanceId));
    FlowView->State->CommitMutation();
}

TEST_F(TJobManagerTest, KeepsPublishedTargetWhileDiscoveryIsPendingOrRejected)
{
    const TResourceId resourceId("resource");
    auto spec = New<TPipelineSpec>();
    spec->Resources[resourceId] = MakeCapturingResourceSpec();
    Prepare(spec, New<TDynamicPipelineSpec>());
    FlowView->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Working, TestVersionProvider());
    JobManager->UpdateResourceControllers(FlowView);
    const auto& targets = FlowView->State->ExecutionSpec->ResourceTargetRevisions;
    auto version = targets->GetVersion();
    auto revision = GetOrCrash(targets->GetValue(), resourceId)->RevisionId;

    auto discovery = NewPromise<void>();
    TCapturingResourceController::Discovery = discovery.ToFuture();
    JobManager->UpdateResourceControllers(FlowView);
    EXPECT_EQ(targets->GetVersion(), version);
    EXPECT_EQ(GetOrCrash(targets->GetValue(), resourceId)->RevisionId, revision);
    EXPECT_TRUE(StatusProfiler->GetStatus().Errors.contains("/resource_controllers/resource/target_revision"));

    TCapturingResourceController::Discovery = MakeFuture<void>(TError("Rejected resource parameters"));
    JobManager->UpdateResourceControllers(FlowView);
    EXPECT_EQ(targets->GetVersion(), version);
    EXPECT_EQ(GetOrCrash(targets->GetValue(), resourceId)->RevisionId, revision);
    EXPECT_TRUE(StatusProfiler->GetStatus().Errors.contains("/resource_controllers/resource/target_revision"));

    TCapturingResourceController::Discovery = OKFuture;
    JobManager->UpdateResourceControllers(FlowView);
    EXPECT_EQ(targets->GetVersion(), version);
    EXPECT_TRUE(StatusProfiler->GetStatus().Errors.empty());
}

TEST_F(TJobManagerTest, SuccessfulNullClearsPublishedResourceTarget)
{
    const TResourceId resourceId("resource");
    auto spec = New<TPipelineSpec>();
    spec->Resources[resourceId] = MakeCapturingResourceSpec();
    Prepare(spec, New<TDynamicPipelineSpec>());
    FlowView->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Working, TestVersionProvider());
    JobManager->UpdateResourceControllers(FlowView);
    ASSERT_TRUE(FlowView->State->ExecutionSpec->ResourceTargetRevisions->GetValue().contains(resourceId));

    TCapturingResourceController::TargetSpec.reset();
    JobManager->UpdateResourceControllers(FlowView);
    EXPECT_TRUE(FlowView->State->ExecutionSpec->ResourceTargetRevisions->GetValue().empty());
    EXPECT_TRUE(StatusProfiler->GetStatus().Errors.empty());
}

TEST_F(TJobManagerTest, DiscardedPublicationDoesNotReplaceCommittedTarget)
{
    const TResourceId resourceId("resource");
    auto spec = New<TPipelineSpec>();
    spec->Resources[resourceId] = MakeCapturingResourceSpec();
    Prepare(spec, New<TDynamicPipelineSpec>());
    FlowView->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Working, TestVersionProvider());
    JobManager->UpdateResourceControllers(FlowView);
    auto committedState = FlowView->State;
    auto committedTarget = GetOrCrash(committedState->ExecutionSpec->ResourceTargetRevisions->GetValue(), resourceId);

    FlowView->State = committedState->Clone();
    TCapturingResourceController::TargetSpec = "replacement";
    ++TCapturingResourceController::TargetRevisionId;
    JobManager->UpdateResourceControllers(FlowView);
    EXPECT_GT(GetOrCrash(FlowView->State->ExecutionSpec->ResourceTargetRevisions->GetValue(), resourceId)->RevisionId,
        committedTarget->RevisionId);

    FlowView->State = committedState;
    auto discovery = NewPromise<void>();
    TCapturingResourceController::Discovery = discovery.ToFuture();
    JobManager->UpdateResourceControllers(FlowView);
    auto target = GetOrCrash(FlowView->State->ExecutionSpec->ResourceTargetRevisions->GetValue(), resourceId);
    EXPECT_EQ(target->RevisionId, committedTarget->RevisionId);
    EXPECT_TRUE(NYTree::AreNodesEqual(target->Spec, committedTarget->Spec));
}

TEST_F(TJobManagerTest, InactivePipelineDoesNotRepublishResourceTargets)
{
    const TResourceId resourceId("resource");
    auto spec = New<TPipelineSpec>();
    spec->Resources[resourceId] = MakeCapturingResourceSpec();
    Prepare(spec, New<TDynamicPipelineSpec>());
    FlowView->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Working, TestVersionProvider());
    const auto& executionSpec = FlowView->State->ExecutionSpec;
    const auto& targets = executionSpec->ResourceTargetRevisions;

    for (auto state : {EPipelineState::Stopped, EPipelineState::Paused, EPipelineState::Completed}) {
        JobManager->UpdateResourceControllers(FlowView);
        ASSERT_TRUE(targets->GetValue().contains(resourceId));
        auto revisionId = GetOrCrash(targets->GetValue(), resourceId)->RevisionId;
        executionSpec->PipelineState->TrySetValue(state, TestVersionProvider());
        JobManager->UpdateResourceControllers(FlowView);
        EXPECT_TRUE(targets->GetValue().empty());
        JobManager->UpdateResourceControllers(FlowView);
        EXPECT_TRUE(targets->GetValue().empty());

        auto discovery = NewPromise<void>();
        TCapturingResourceController::Discovery = discovery.ToFuture();
        executionSpec->PipelineState->TrySetValue(EPipelineState::Working, TestVersionProvider());
        JobManager->UpdateResourceControllers(FlowView);
        EXPECT_TRUE(targets->GetValue().empty());
        discovery.Set();
        JobManager->UpdateResourceControllers(FlowView);
        EXPECT_EQ(GetOrCrash(targets->GetValue(), resourceId)->RevisionId, revisionId);
    }
}

TEST_F(TJobManagerTest, ReportsEachWorkerGroupMinimum)
{
    const TWorkerGroupId workerGroup("gpu");
    auto spec = New<TPipelineSpec>();
    spec->Computations["default-computation"] = CreateGenericComputationSpec<TSimpleComputation>();
    spec->Computations["gpu-computation"] = CreateGenericComputationSpec<TSimpleComputation>(workerGroup);
    auto dynamicSpec = New<TDynamicPipelineSpec>();
    dynamicSpec->JobManager->MinimumWorkerCount = 2;
    auto groupOverride = New<TDynamicJobManagerSpec>();
    groupOverride->MinimumWorkerCount = 3;
    dynamicSpec->JobManager->WorkerGroupOverride[workerGroup] = groupOverride;
    Prepare(spec, dynamicSpec);

    auto defaultWorker = New<NFlow::TWorker>();
    defaultWorker->RpcAddress = "default-worker";
    FlowView->State->Workers[defaultWorker->RpcAddress] = std::move(defaultWorker);
    for (int index = 0; index < 2; ++index) {
        auto worker = New<NFlow::TWorker>();
        worker->RpcAddress = Format("gpu-worker-%v", index);
        worker->Groups.push_back(workerGroup);
        FlowView->State->Workers[worker->RpcAddress] = std::move(worker);
    }

    FlowView->State->StartMutation();
    JobManager->DistributeJobs(FlowView);
    FlowView->State->CommitMutation();

    const auto errors = StatusProfiler->GetStatus().Errors;
    ASSERT_EQ(errors.size(), 2u);
    ASSERT_TRUE(errors.contains("/insufficient_workers/default"));
    EXPECT_EQ(
        errors.at("/insufficient_workers/default").GetMessage(),
        "Too few workers (Count: 1, Required: 2)");
    ASSERT_TRUE(errors.contains("/insufficient_workers/groups/gpu"));
    EXPECT_EQ(
        errors.at("/insufficient_workers/groups/gpu").GetMessage(),
        "Too few workers in worker group \"gpu\" (Count: 2, Required: 3)");
}

////////////////////////////////////////////////////////////////////////////////

class TJobBalancerTest
    : public TJobManagerTest
{
public:
    static constexpr double BaseCpuLoad = 100;
    //! Slow balancing gets a wall-clock budget per round, and a sanitizer build spends a short
    //! budget on the fast path before the slow path even starts; the budget is stretched for it.
#if defined(_tsan_enabled_)
    static constexpr int SanitizerSlowdown = 10;
#elif defined(_asan_enabled_) || defined(_msan_enabled_)
    static constexpr int SanitizerSlowdown = 4;
#else
    static constexpr int SanitizerSlowdown = 1;
#endif

    int WorkerCount{};
    THashMap<TWorkerGroupId, int> WorkerCountByGroup;
    int ComputationCount{};
    THashMap<TWorkerGroupId, int> ComputationCountByGroup;
    THashMap<TComputationId, TComputationDescription> ComputationDescriptions;
    THashMap<TComputationId, std::map<TPartitionId, double>> DeviatingPartitions;
    bool AsyncBalancer = false;

    void DistributeJobs()
    {
        YT_ASSERT(FlowView);
        YT_ASSERT(JobManager);
        FlowView->State->StartMutation();
        JobManager->DistributeJobs(FlowView);
        if (AsyncBalancer) {
            TInstant start = TInstant::Now();
            while (FlowView->State->ExecutionSpec->Layout->Jobs.size() != FlowView->State->ExecutionSpec->Layout->Partitions.size() &&
                TInstant::Now() < start + MaxBalanceWait) {
                NConcurrency::TDelayedExecutor::WaitForDuration(MinBalanceStep);
                JobManager->DistributeJobs(FlowView);
            }
            ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Jobs.size(), FlowView->State->ExecutionSpec->Layout->Partitions.size());
        }

        FlowView->State->CommitMutation();

        // With graceful move, DistributeJobs only signals a move (sets a pending target +
        // FinishAfterCurrentEpoch); the actual move happens in CheckCompletedPartitions once
        // the job finishes its epoch. Simulate that finish so balancer tests converge the same
        // way they do with graceful move disabled. No-op when nothing is pending.
        CompleteGracefulMoves();

        std::set<TPartitionId> jobPartitions;
        std::set<TPartitionId> partitions;
        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            partitions.insert(partitionId);
        }
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            jobPartitions.insert(job->PartitionId);
        }
        ASSERT_EQ(jobPartitions, partitions);
    }

    //! Completes any in-flight graceful moves: for every partition that DistributeJobs marked
    //! with a pending graceful rebalance, report its current job as finished with the typed
    //! GracefulShutdown error and run CheckCompletedPartitions, which recreates the job on the
    //! target worker (mirroring one controller iteration). No-op without pending moves.
    void CompleteGracefulMoves()
    {
        std::vector<TPartitionId> pending;
        for (const auto& [partitionId, ephemeralState] : FlowView->EphemeralState->Partitions) {
            if (ephemeralState && ephemeralState->PendingGracefulRebalanceWorkerAddress.has_value()) {
                pending.push_back(partitionId);
            }
        }
        if (pending.empty()) {
            return;
        }

        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        for (const auto& partitionId : pending) {
            const auto& partition = layout->Partitions.at(partitionId);
            if (!partition->CurrentJobId) {
                continue;
            }
            auto& status = FlowView->Feedback->PartitionJobStatuses[partitionId];
            if (!status) {
                status = New<TPartitionJobStatus>();
            }
            if (!status->CurrentJobStatus) {
                status->CurrentJobStatus = New<TJobStatus>();
            }
            ToProto(status->CurrentJobStatus->mutable_job_id(), *partition->CurrentJobId);
            status->CurrentJobStatus->set_is_finished(true);
            ToProto(status->CurrentJobStatus->mutable_error(), TError(NFlow::EErrorCode::GracefulShutdown, "Job finished by graceful shutdown signal"));
            status->CurrentJobStatus->set_epoch(1);
            status->CurrentJobStatus->set_update_time(TInstant::Now().MicroSeconds());
        }

        FlowView->State->StartMutation();
        JobManager->CheckCompletedPartitions(FlowView);
        FlowView->State->CommitMutation();
    }

    void PrepareBalancerTest(int workerCount, const std::vector<TComputationDescription>& computationDescriptions, double exceedCountAllowed = 1, TDuration timeToBalance = TDuration::MilliSeconds(50), bool cpuAwareBalancer = true, bool asyncBalancer = false)
    {
        std::vector<TWorkerGroupDescription> workerDescriptions(1);
        workerDescriptions[0].WorkerCount = workerCount;
        PrepareBalancerTest(workerDescriptions, computationDescriptions, exceedCountAllowed, timeToBalance, cpuAwareBalancer, asyncBalancer);
    }

    void PrepareBalancerTest(const std::vector<TWorkerGroupDescription>& workerDescriptions, const std::vector<TComputationDescription>& computationDescriptions, double exceedCountAllowed = 1, TDuration timeToBalance = TDuration::MilliSeconds(50), bool cpuAwareBalancer = true, bool asyncBalancer = false)
    {
        AsyncBalancer = asyncBalancer;
        WorkerCount = 0;
        WorkerCountByGroup.clear();
        for (const auto& workerDescription : workerDescriptions) {
            for (const auto& group : workerDescription.Groups) {
                WorkerCountByGroup[group] += workerDescription.WorkerCount;
            }
            WorkerCount += workerDescription.WorkerCount;
        }
        ComputationDescriptions.clear();
        ComputationCountByGroup.clear();
        for (int i = 0; i < std::ssize(computationDescriptions); i++) {
            ComputationDescriptions[GetComputationId(i)] = computationDescriptions[i];
            ComputationCountByGroup[computationDescriptions[i].WorkerGroup]++;
        }
        ComputationCount = std::ssize(computationDescriptions);

        size_t totalPartitionCount = 0;
        auto spec = New<TPipelineSpec>();
        auto dynamicSpec = New<TDynamicPipelineSpec>();
        dynamicSpec->JobManager->BalancerType = cpuAwareBalancer ? EJobBalancerType::CpuAware : EJobBalancerType::Greedy;
        dynamicSpec->JobManager->RebalanceSyncPeriod = timeToBalance;
        dynamicSpec->JobManager->RebalanceTargetDeviation = 0.01;
        dynamicSpec->JobManager->RebalanceCountExceedAllowed = exceedCountAllowed;
        // These tests exercise the raw (de)balancing logic, so bypass the even-load gate by default.
        // The gate itself is covered by the RebalanceMinCpuSpread* tests below, which clear this flag.
        dynamicSpec->JobManager->DisableEvenLoadGate = true;
        dynamicSpec->JobManager->AsyncBalancing = asyncBalancer;
        dynamicSpec->JobManager->RebalanceActionMinTime = TDuration::MilliSeconds(1);
        for (int i = 0; i < std::ssize(computationDescriptions); i++) {
            totalPartitionCount += computationDescriptions[i].PartitionCount;
            TComputationId computationId = GetComputationId(i);
            const TComputationDescription& computationDescription = computationDescriptions[i];
            spec->Computations[computationId] = CreateGenericComputationSpec<TSimpleComputation>(computationDescriptions[i].WorkerGroup);
            dynamicSpec->Computations[computationId] = New<TDynamicComputationSpec>();
            dynamicSpec->Computations[computationId]->Parameters->AddChild("desired_partition_count", NYTree::ConvertToNode(computationDescription.PartitionCount));
        }
        Prepare(spec, dynamicSpec);
        ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 0u);
        FlowView->State->StartMutation();
        JobManager->DoPartitioning(FlowView);
        FlowView->State->CommitMutation();

        int i = 0;
        for (const auto& workerDescription : workerDescriptions) {
            for (int j = 0; j < workerDescription.WorkerCount; j++) {
                std::string workerAddress = GetWorkerAddress(i++);
                auto worker = New<NFlow::TWorker>();
                worker->RpcAddress = workerAddress;
                worker->Groups = workerDescription.Groups;
                FlowView->State->Workers[workerAddress] = worker;
            }
        }

        ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), totalPartitionCount);
    }

    THashMap<TPartitionId, double> GetComplexities()
    {
        return NBalancer::GetPartitionComplexities(
            FlowView,
            JobManager->GetComputationControllers(),
            FlowView->CurrentDynamicSpec->GetValue()->JobManager,
            TWorkerGroupId());
    }

    TJobPtr GetJob(const TPartitionId& partitionId)
    {
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        return layout->Jobs.at(*layout->Partitions.at(partitionId)->CurrentJobId);
    }

    //! The id the feedback stamps on a status: the current job's, or none for a jobless partition.
    TJobId GetCurrentJobId(const TPartitionId& partitionId)
    {
        return FlowView->State->ExecutionSpec->Layout->Partitions.at(partitionId)->CurrentJobId.value_or(TJobId());
    }

    std::vector<TPartitionId> GetPartitionIds()
    {
        std::vector<TPartitionId> result;
        for (const auto& [partitionId, _] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            result.push_back(partitionId);
        }
        return result;
    }

    //! Replaces the status of the partition's current job; |cpuUsage10m| is optional, the
    //! 30-second rate is always set so that the legacy fallback is observable.
    TJobStatusPtr SetJobStatus(
        const TPartitionId& partitionId,
        std::optional<double> cpuUsage10m,
        TInstant startTime = TInstant::Now() - TDuration::Hours(1),
        std::optional<TInstant> metricsStartTime = std::nullopt)
    {
        auto partitionJobStatus = New<TPartitionJobStatus>();
        partitionJobStatus->CurrentJobStatus = New<TJobStatus>();
        auto& status = partitionJobStatus->CurrentJobStatus;
        ToProto(status->mutable_job_id(), GetJob(partitionId)->JobId);
        status->set_start_time(startTime.MicroSeconds());
        if (cpuUsage10m) {
            status->mutable_performance_metrics()->set_cpu_usage_10m(*cpuUsage10m);
        }
        status->mutable_performance_metrics()->set_cpu_usage_30s(cpuUsage10m.value_or(BaseCpuLoad) * 2);
        if (metricsStartTime) {
            status->mutable_performance_metrics()->set_metrics_start_time(metricsStartTime->MicroSeconds());
        }
        FlowView->Feedback->PartitionJobStatuses[partitionId] = partitionJobStatus;
        return status;
    }

    static constexpr TStringBuf TestFlowCoreVersion = "test-flow-core";

    //! Mature statuses carrying everything a worker-coefficient observation needs.
    void SetMatureStatusesWithRates(double cpuUsage, double messagesPerSecond, TVersion pipelineSpecVersion)
    {
        for (const auto& partitionId : GetPartitionIds()) {
            auto status = SetJobStatus(partitionId, cpuUsage, TInstant::Now() - TDuration::Hours(1), TInstant::Now() - TDuration::Minutes(25));
            status->mutable_performance_metrics()->set_messages_per_second_10m(messagesPerSecond);
            status->mutable_performance_metrics()->set_flow_core_version(std::string(TestFlowCoreVersion));
            status->mutable_performance_metrics()->set_pipeline_spec_version(pipelineSpecVersion.Underlying());
        }
    }

    const TBalancerGroupStatePtr& GetBalancerGroupState(const TWorkerGroupId& workerGroup = TWorkerGroupId())
    {
        return FlowView->State->BalancerState->Groups.at(workerGroup);
    }

    //! Uniform mature 10-minute rates on jobs younger than the legacy worker-coefficient
    //! stabilization interval, so that legacy coefficients stay at 1 and complexities are exact.
    void SetCpuLoadUniformWithUnitWorkerCoefs()
    {
        for (const auto& partitionId : GetPartitionIds()) {
            SetJobStatus(partitionId, BaseCpuLoad, TInstant::Now() - TDuration::Minutes(5));
        }
    }

    void SetMetricsHistory(
        const TPartitionId& partitionId,
        const std::string& workerAddress,
        double cpuUsage,
        std::optional<double> messagesPerSecond = std::nullopt,
        std::optional<TVersion> pipelineSpecVersion = std::nullopt)
    {
        auto history = New<TPartitionMetricsHistory>();
        history->WorkerAddress = workerAddress;
        history->CpuUsage = cpuUsage;
        history->MessagesPerSecond = messagesPerSecond;
        history->FlowCoreVersion = TestFlowCoreVersion;
        history->PipelineSpecVersion = pipelineSpecVersion;
        FlowView->State->BalancerState->PartitionHistories[partitionId] = std::move(history);
    }

    TPartitionMetricsHistoryPtr GetMetricsHistory(const TPartitionId& partitionId)
    {
        auto* history = FlowView->State->BalancerState->PartitionHistories.FindPtr(partitionId);
        return history ? *history : nullptr;
    }

    int GetPartitionCount(std::optional<TComputationId> computationId)
    {
        if (!computationId) {
            return FlowView->State->ExecutionSpec->Layout->Partitions.size();
        }
        int result = 0;
        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            if (computationId && partition->ComputationId != *computationId) {
                continue;
            }
            result++;
        }
        return result;
    }

    THashMap<std::string, int> GetJobCountOnWorker(std::optional<TComputationId> computationId = std::nullopt)
    {
        THashMap<std::string, int> result;
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            const auto& partition = FlowView->State->ExecutionSpec->Layout->Partitions.at(job->PartitionId);
            if (computationId && partition->ComputationId != computationId) {
                continue;
            }
            result[job->WorkerAddress]++;
        }
        return result;
    }

    THashMap<std::string, double> GetCpuLoadOnWorker(std::optional<TComputationId> computationId = std::nullopt)
    {
        THashMap<std::string, double> result;
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            const auto& partition = FlowView->State->ExecutionSpec->Layout->Partitions.at(job->PartitionId);
            if (computationId && partition->ComputationId != computationId) {
                continue;
            }
            auto partitionJobStatus = FlowView->Feedback->PartitionJobStatuses.at(job->PartitionId);
            result[job->WorkerAddress] += partitionJobStatus->CurrentJobStatus->performance_metrics().cpu_usage_10m();
        }
        return result;
    }

    void SetCpuLoadUniform()
    {
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            auto partitionJobStatus = New<TPartitionJobStatus>();
            partitionJobStatus->CurrentJobStatus = New<TJobStatus>();
            ToProto(partitionJobStatus->CurrentJobStatus->mutable_job_id(), jobId);
            partitionJobStatus->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_10m(BaseCpuLoad);
            partitionJobStatus->CurrentJobStatus->set_start_time((TInstant::Now() - TDuration::Hours(1)).MicroSeconds());

            FlowView->Feedback->PartitionJobStatuses[job->PartitionId] = partitionJobStatus;
        }
    }

    void PrepareEvenPlacement()
    {
        PrepareBalancerTest(/*workerCount*/ 2, {TComputationDescription{/*PartitionCount*/ 4, {}}});
        DistributeJobs();
        SetCpuLoadUniform();
        DistributeJobs();
        auto jobCountByWorker = GetJobCountOnWorker();
        ASSERT_EQ(jobCountByWorker[GetWorkerAddress(0)], 2);
        ASSERT_EQ(jobCountByWorker[GetWorkerAddress(1)], 2);
    }

    THashMap<TPartitionId, std::string> GetWorkerByPartition()
    {
        THashMap<TPartitionId, std::string> result;
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            result[job->PartitionId] = job->WorkerAddress;
        }
        return result;
    }

    THashMap<TPartitionId, i64> SplitByWorker(i64 onWorker0, i64 elsewhere)
    {
        THashMap<TPartitionId, i64> result;
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            result[job->PartitionId] = job->WorkerAddress == GetWorkerAddress(0) ? onWorker0 : elsewhere;
        }
        return result;
    }

    i64 GetWorkerSpread(const THashMap<TPartitionId, i64>& valueByPartition)
    {
        THashMap<std::string, i64> valueByWorker;
        for (const auto& [workerAddress, worker] : FlowView->State->Workers) {
            valueByWorker[workerAddress] = 0;
        }
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            valueByWorker[job->WorkerAddress] += GetOrCrash(valueByPartition, job->PartitionId);
        }
        const auto& range = valueByWorker | std::views::values;
        return std::ranges::max(range) - std::ranges::min(range);
    }

    static TJobStatus::TJobEntityLimitStatus& GetInputBufferLimit(const TJobStatusPtr& status, TStringBuf streamId)
    {
        return (*(*status->mutable_input_limits())[std::string(InputBufferBytesLimitType)].mutable_streams())[std::string(streamId)];
    }

    void BalanceWithMemoryWeight(const std::function<void(const TJobPtr&, const TJobStatusPtr&)>& fill)
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->BalanceWeights[EBalanceResource::Memory] = 1.0;
        dynamicSpec->JobManager->DisableEvenLoadGate = std::nullopt;
        JobManager->Reconfigure(dynamicSpec);

        for (int iteration = 0; iteration < 30; ++iteration) {
            for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
                auto status = New<TPartitionJobStatus>();
                status->CurrentJobStatus = New<TJobStatus>();
                ToProto(status->CurrentJobStatus->mutable_job_id(), jobId);
                status->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_10m(BaseCpuLoad);
                status->CurrentJobStatus->set_start_time((TInstant::Now() - TDuration::Hours(1)).MicroSeconds());
                fill(job, status->CurrentJobStatus);
                FlowView->Feedback->PartitionJobStatuses[job->PartitionId] = status;
            }
            DistributeJobs();
        }
    }

    void CheckUniformLoad()
    {
        for (const auto& [computationId, computationDescription] : ComputationDescriptions) {
            auto jobCounts = MapValues(GetJobCountOnWorker(computationId));
            ASSERT_LE(std::ranges::max(jobCounts), std::ranges::min(jobCounts) + 1) << Format("Computation %v is not distributed equally", computationId);
        }
    }

    void SetCpuLoadSlowWorker(const std::set<std::string>& slowWorkerAddresses, double slowWorkerFactor)
    {
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            auto partitionJobStatus = New<TPartitionJobStatus>();
            partitionJobStatus->CurrentJobStatus = New<TJobStatus>();
            ToProto(partitionJobStatus->CurrentJobStatus->mutable_job_id(), jobId);
            if (slowWorkerAddresses.contains(job->WorkerAddress)) {
                partitionJobStatus->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_10m(slowWorkerFactor * BaseCpuLoad);
            } else {
                partitionJobStatus->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_10m(BaseCpuLoad);
            }
            partitionJobStatus->CurrentJobStatus->set_start_time((TInstant::Now() - TDuration::Hours(1)).MicroSeconds());

            FlowView->Feedback->PartitionJobStatuses[job->PartitionId] = partitionJobStatus;
        }
    }

    void CheckSlowWorkerLoad(const std::set<std::string>& slowWorkerAddresses, double slowWorkerFactor, double allowedMargin = 1.15)
    {
        // Some of the "effective" worker coefficient will be inevitable attributed by the balancer to the partitions complexities.
        // Therefore, we must check with some tolerance to our "perfect" expectation - that is allowedMargin.
        for (const auto& [computationId, computationDescription] : ComputationDescriptions) {
            double sumFactor = WorkerCount + slowWorkerAddresses.size() * (slowWorkerFactor - 1);
            double avgFactor = sumFactor / WorkerCount;
            auto jobCountRange = MapValues(GetJobCountOnWorker(computationId));
            double sumJobCount = std::accumulate(jobCountRange.begin(), jobCountRange.end(), 0);
            double avgJobCount = sumJobCount / WorkerCount;

            for (const auto& [workerAddress, jobCount] : GetJobCountOnWorker(computationId)) {
                double myFactor = 1;
                if (slowWorkerAddresses.contains(workerAddress)) {
                    myFactor = slowWorkerFactor;
                }

                double expectedJobCount = avgJobCount / myFactor * avgFactor;
                ASSERT_LE(jobCount, expectedJobCount * allowedMargin) << Format("Computation %v is not distributed equally: too much workload on worker %v", computationId, workerAddress);
            }
        }
    }

    void InitializeCpuLoadDeviatingPartitions()
    {
        DeviatingPartitions.clear();

        std::map<TComputationId, std::vector<TPartitionId>> partitionsByComputation;
        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            partitionsByComputation[partition->ComputationId].push_back(partitionId);
        }

        for (const auto& [computationId, description] : ComputationDescriptions) {
            auto& partitions = partitionsByComputation[computationId];
            // Here we expect all partitions to be already assigned to workers.
            // We try to put deviating partitions "compactly" to as few workers as possible.
            // This is done deliberately - as opposite to the ideal situation balancer should try to achieve - where they are distributed evenly.
            std::ranges::sort(partitions, [&] (const auto& lhs, const auto& rhs) {
                const auto& lhsPartition = FlowView->State->ExecutionSpec->Layout->Partitions.at(lhs);
                const auto& rhsPartition = FlowView->State->ExecutionSpec->Layout->Partitions.at(rhs);
                const auto& lhsJob = FlowView->State->ExecutionSpec->Layout->Jobs.at(lhsPartition->CurrentJobId.value());
                const auto& rhsJob = FlowView->State->ExecutionSpec->Layout->Jobs.at(rhsPartition->CurrentJobId.value());

                return lhsJob->WorkerAddress < rhsJob->WorkerAddress;
            });

            DeviatingPartitions[computationId].clear();
            int pos = 0;
            for (const auto& deviatingDescription : description.DeviatingPartitions) {
                for (int i = 0; i < deviatingDescription.Count; ++i) {
                    const auto& partitionId = partitionsByComputation[computationId][pos++];
                    DeviatingPartitions[computationId].insert({partitionId, deviatingDescription.Factor});
                }
            }
        }
    }

    void SetCpuLoadDeviatingPartitions()
    {
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            const auto& partitionId = job->PartitionId;
            const auto& partition = FlowView->State->ExecutionSpec->Layout->Partitions.at(partitionId);
            const auto& deviatingPartitions = DeviatingPartitions.at(partition->ComputationId);

            auto partitionJobStatus = New<TPartitionJobStatus>();
            partitionJobStatus->CurrentJobStatus = New<TJobStatus>();
            ToProto(partitionJobStatus->CurrentJobStatus->mutable_job_id(), GetCurrentJobId(partitionId));
            partitionJobStatus->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_10m((GetOrDefault(deviatingPartitions, partitionId, 1.0)) * BaseCpuLoad);
            partitionJobStatus->CurrentJobStatus->set_start_time((TInstant::Now() - TDuration::Hours(1)).MicroSeconds());

            FlowView->Feedback->PartitionJobStatuses[partitionId] = partitionJobStatus;
        }
    }

    double GetMinMaxDiffCpuLoad(std::optional<TComputationId> computationId = std::nullopt)
    {
        auto range = MapValues(GetCpuLoadOnWorker(computationId));
        return std::ranges::max(range) - std::ranges::min(range);
    }

    int GetMinMaxDiffJobCount(std::optional<TComputationId> computationId = std::nullopt)
    {
        auto range = MapValues(GetJobCountOnWorker(computationId));
        return std::ranges::max(range) - std::ranges::min(range);
    }

    //! Balances the deviating partitions until every computation's CPU load spread is within
    //! |expectedDiff|, then |settledRounds| more rounds to catch a layout that does not stay there.
    //! The rounds it takes depend on the build: the slow balancer gets a wall-clock budget per round.
    void BalanceDeviatingPartitionsUntilEven(double expectedDiff, int maxRounds = 40, int settledRounds = 5)
    {
        auto isEven = [&] {
            for (int i = 0; i < ComputationCount; ++i) {
                if (GetMinMaxDiffCpuLoad(GetComputationId(i)) > expectedDiff) {
                    return false;
                }
            }
            return true;
        };
        // The first round also publishes the statuses the spread is read from.
        int round = 0;
        do {
            SetCpuLoadDeviatingPartitions();
            DistributeJobs();
            ++round;
        } while (round < maxRounds && !isEven());
        for (int i = 0; i < settledRounds; ++i) {
            SetCpuLoadDeviatingPartitions();
            DistributeJobs();
        }
        for (int i = 0; i < ComputationCount; ++i) {
            const auto& computationId = GetComputationId(i);
            double diameterLoad = GetMinMaxDiffCpuLoad(computationId);
            ASSERT_LE(diameterLoad, expectedDiff) << Format("Computation %v is not distributed equally by CPU load", computationId);
        }
    }

    TComputationId GetComputationId(int num)
    {
        return TComputationId("Computation" + ToString(num));
    }

    std::string GetWorkerAddress(int num)
    {
        return "flow" + ToString(num);
    }

    TWorkerGroupId GetWorkerGroupId(int num)
    {
        return TWorkerGroupId(Format("group%v", num));
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_F(TJobBalancerTest, JobGenerationIncreasesOnRecreation)
{
    Reset();
    PrepareBalancerTest(/*workerCount*/ 1, {{/*PartitionCount*/ 1, {}}});
    DistributeJobs();

    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    ASSERT_EQ(layout->Partitions.size(), 1u);
    const auto partitionId = layout->Partitions.begin()->first;
    const auto& partition = layout->Partitions.at(partitionId);
    ASSERT_TRUE(partition->CurrentJobId);
    const auto oldJobId = *partition->CurrentJobId;
    const auto oldGeneration = layout->Jobs.at(oldJobId)->Generation;
    EXPECT_GT(oldGeneration.Underlying(), 0u);

    FlowView->State->StartMutation();
    layout->RemoveJob(oldJobId, EJobFinishReason::Rebalanced);
    FlowView->State->CommitMutation();

    DistributeJobs();

    const auto& newPartition = layout->Partitions.at(partitionId);
    ASSERT_TRUE(newPartition->CurrentJobId);
    EXPECT_NE(*newPartition->CurrentJobId, oldJobId);
    EXPECT_GT(layout->Jobs.at(*newPartition->CurrentJobId)->Generation, oldGeneration);
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TJobManagerTest, PrepareNewComputation)
{
    auto spec = New<TPipelineSpec>();
    spec->Computations["SmallComputation"] = CreateGenericComputationSpec<TSimpleComputation>();
    spec->Computations["Computation"] = CreateGenericComputationSpec<TSimpleComputation>();
    spec->Computations["BigComputation"] = CreateGenericComputationSpec<TSimpleComputation>();

    auto dynamicSpec = New<TDynamicPipelineSpec>();
    dynamicSpec->JobManager->AsyncBalancing = false;
    dynamicSpec->Computations["SmallComputation"] = New<TDynamicComputationSpec>();
    dynamicSpec->Computations["SmallComputation"]->Parameters->AddChild("desired_partition_count", NYTree::ConvertToNode(1u));
    dynamicSpec->Computations["Computation"] = New<TDynamicComputationSpec>();
    dynamicSpec->Computations["Computation"]->Parameters->AddChild("desired_partition_count", NYTree::ConvertToNode(3u));
    dynamicSpec->Computations["BigComputation"] = New<TDynamicComputationSpec>();
    dynamicSpec->Computations["BigComputation"]->Parameters->AddChild("desired_partition_count", NYTree::ConvertToNode(8u));

    Prepare(spec, dynamicSpec);

    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 0u);

    FlowView->State->StartMutation();
    JobManager->DoPartitioning(FlowView);

    // 1 + 3 + 8
    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->GetUpdated(), 12);
    ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->Partitions.size(), 12u);
    THashMap<TComputationId, std::vector<TKeyRange>> ranges;
    THashSet<TPartitionId> partitionIds;
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        ASSERT_TRUE(partition->PartitionId);
        ASSERT_EQ(partitionId, partition->PartitionId);
        ASSERT_EQ(partitionIds.contains(partition->PartitionId), false);
        partitionIds.insert(partition->PartitionId);
        ASSERT_EQ(partition->State, EPartitionState::Executing);
        ASSERT_TRUE(partition->LowerKey && partition->UpperKey);
        ranges[partition->ComputationId].push_back({*partition->LowerKey, *partition->UpperKey});
    }
    for (auto& [computationId, values] : ranges) {
        Sort(values);
    }

    const THashMap<TComputationId, std::vector<TKeyRange>> expected = {
        {"SmallComputation", {
                MakeUintKeyRange(0x0000000000000000, {}),
                             }},
        {"Computation", {
                MakeUintKeyRange(0x0000000000000000, 0x5555555555555556),
                MakeUintKeyRange(0x5555555555555556, 0xAAAAAAAAAAAAAAAB),
                MakeUintKeyRange(0xAAAAAAAAAAAAAAAB, {}),
                        }},
        {"BigComputation", {
                MakeUintKeyRange(0x0000000000000000, 0x2000000000000000),
                MakeUintKeyRange(0x2000000000000000, 0x4000000000000000),
                MakeUintKeyRange(0x4000000000000000, 0x6000000000000000),
                MakeUintKeyRange(0x6000000000000000, 0x8000000000000000),
                MakeUintKeyRange(0x8000000000000000, 0xA000000000000000),
                MakeUintKeyRange(0xA000000000000000, 0xC000000000000000),
                MakeUintKeyRange(0xC000000000000000, 0xE000000000000000),
                MakeUintKeyRange(0xE000000000000000, {}),
                           }}};
    ASSERT_EQ(ranges, expected);
}

////////////////////////////////////////////////////////////////////////////////

class TTraverseIsolationTest
    : public TJobManagerTest
{
public:
    void PrepareTwoComputations(bool failListing = false)
    {
        auto spec = New<TPipelineSpec>();
        spec->Computations["healthy"] = CreateGenericComputationSpec<TSimpleComputation>();
        auto& healthy = spec->Computations["healthy"];
        healthy->InputStreamIds.clear();
        healthy->KeyVisitorStreams["input"] = New<TKeyVisitorStreamSpec>();
        auto& broken = spec->Computations["broken"];
        broken = CreateGenericComputationSpec<TSimpleComputation>();
        broken->InputStreamIds.clear();
        auto source = New<TSourceSpec>();
        source->SourceClassName = TypeName<TFailingFutureSource>();
        broken->SourceStreams["input"] = std::move(source);
        auto dynamicSpec = New<TDynamicPipelineSpec>();
        dynamicSpec->JobManager->AsyncBalancing = false;
        for (const auto& computationId : {TComputationId("healthy"), TComputationId("broken")}) {
            dynamicSpec->Computations[computationId] = New<TDynamicComputationSpec>();
            dynamicSpec->Computations[computationId]->Parameters->AddChild(
                "desired_partition_count",
                NYTree::ConvertToNode(1u));
        }

        Prepare(spec, dynamicSpec);
        TFailingFutureSourceController::LastInitialized.Lock()->FailListing = failListing;
        FlowView->State->StartMutation();
        JobManager->DoPartitioning(FlowView);

        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            auto status = New<TPartitionJobStatus>();
            status->LastTraverseData = TTraverseSnapshot::FromNode(*MakeInputNode(/*epoch*/ 1, TSystemTimestamp(100)));
            FlowView->Feedback->PartitionJobStatuses[partitionId] = std::move(status);
        }
    }

    static TNodeTraverseDataPtr MakeInputNode(i64 epoch, TSystemTimestamp watermark)
    {
        auto stream = New<TStreamTraverseData>();
        stream->Epoch = epoch;
        stream->SystemWatermark = watermark;
        stream->EventWatermark = watermark;
        auto node = New<TNodeTraverseData>();
        node->Streams[TStreamId("input")] = std::move(stream);
        return node;
    }

    static TSystemTimestamp GetInputWatermark(const TFlowViewPtr& flowView, const TComputationId& computationId)
    {
        const auto& node = GetOrCrash(flowView->State->TraverseData->Computations, computationId);
        return GetOrCrash(node->Streams, TStreamId("input"))->SystemWatermark;
    }
};

TEST_F(TTraverseIsolationTest, FailingComputationDoesNotFreezeOthers)
{
    PrepareTwoComputations();
    // The failing computation falls back to its previous node data, as after a controller
    // restart, which recovers it from the persisted traverse data.
    FlowView->State->TraverseData->Computations[TComputationId("broken")] =
        MakeInputNode(/*epoch*/ 0, TSystemTimestamp(50));

    JobManager->AggregateTraverseData(FlowView);

    EXPECT_EQ(GetInputWatermark(FlowView, TComputationId("healthy")), TSystemTimestamp(100));
    EXPECT_EQ(GetInputWatermark(FlowView, TComputationId("broken")), TSystemTimestamp(50));
}

TEST_F(TTraverseIsolationTest, RecoversAfterSourceListingThrows)
{
    PrepareTwoComputations(/*failListing*/ true);
    auto& partitions = FlowView->State->ExecutionSpec->Layout->Partitions;
    ASSERT_GT(partitions.size(), 0u);
    for (const auto& [_, partition] : partitions) {
        EXPECT_EQ(partition->ComputationId, TComputationId("healthy"));
    }
    JobManager->AggregateTraverseData(FlowView);
    EXPECT_EQ(FlowView->EphemeralState->TraverseUncoveredComputations, THashSet<TComputationId>{TComputationId("broken")});

    FlowView->State->CommitMutation();
    JobManager->Commit(FlowView);
    auto source = TFailingFutureSourceController::LastInitialized.Lock();
    source->FailListing = false;
    auto keys = source->ListKeys();
    ASSERT_TRUE(keys && !keys->empty());
    JobManager->BeginIteration(FlowView);
    FlowView->State->StartMutation();
    JobManager->DoPartitioning(FlowView);
    for (const auto& [_, partition] : partitions) {
        if (partition->ComputationId == TComputationId("broken")) {
            ASSERT_TRUE(partition->SourceKey);
            EXPECT_EQ(keys->erase(SplitUniversalPartitionKey(*partition->SourceKey).second), 1u);
        }
    }
    EXPECT_TRUE(keys->empty());
    FlowView->State->CommitMutation();
}

TEST_F(TTraverseIsolationTest, KnownSourceKeysAreScheduledWhileProgressWaitsForTheFutureBound)
{
    PrepareTwoComputations();
    const auto computationId = TComputationId("broken");
    auto source = TFailingFutureSourceController::LastInitialized.Lock();
    ASSERT_TRUE(source);
    auto sourceKeys = source->ListKeys();
    ASSERT_TRUE(sourceKeys && !sourceKeys->empty());
    for (const auto& [_, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        if (partition->ComputationId == computationId) {
            ASSERT_TRUE(partition->SourceKey);
            EXPECT_EQ(partition->State, EPartitionState::Executing);
            const auto [streamId, key] = SplitUniversalPartitionKey(*partition->SourceKey);
            EXPECT_EQ(streamId, TStreamId("input"));
            EXPECT_EQ(sourceKeys->erase(key), 1u);
        }
    }
    EXPECT_TRUE(sourceKeys->empty());
    FlowView->State->TraverseData->Computations[computationId] = MakeInputNode(/*epoch*/ 0, TSystemTimestamp(50));
    JobManager->AggregateTraverseData(FlowView);
    EXPECT_EQ(GetInputWatermark(FlowView, computationId), TSystemTimestamp(50));

    FlowView->State->CommitMutation();
    JobManager->Commit(FlowView);

    TFutureStreamInflight future;
    future.Bounds.MinSystemTimestamp = TSystemTimestamp(80);
    future.Bounds.MinEventTimestamp = TSystemTimestamp(80);
    source->FutureInflight = std::move(future);
    JobManager->BeginIteration(FlowView);
    JobManager->AggregateTraverseData(FlowView);
    EXPECT_EQ(GetInputWatermark(FlowView, computationId), TSystemTimestamp(80));
}

TEST_F(TTraverseIsolationTest, SuccessfulComputationDoesNotRegressWatermark)
{
    PrepareTwoComputations();
    FlowView->State->TraverseData->Computations[TComputationId("healthy")] =
        MakeInputNode(/*epoch*/ 1, TSystemTimestamp(100));
    FlowView->State->TraverseData->Computations[TComputationId("broken")] =
        MakeInputNode(/*epoch*/ 0, TSystemTimestamp(50));

    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        if (partition->ComputationId != TComputationId("healthy")) {
            continue;
        }
        GetOrCrash(FlowView->Feedback->PartitionJobStatuses, partitionId)->LastTraverseData =
            TTraverseSnapshot::FromNode(*MakeInputNode(/*epoch*/ 1, TSystemTimestamp(50)));
    }

    JobManager->AggregateTraverseData(FlowView);

    EXPECT_EQ(GetInputWatermark(FlowView, TComputationId("healthy")), TSystemTimestamp(100));
}

TEST_F(TTraverseIsolationTest, FailingComputationWithoutPreviousDataAborts)
{
    PrepareTwoComputations();

    EXPECT_THROW(JobManager->AggregateTraverseData(FlowView), std::exception);
}

TEST_F(TTraverseIsolationTest, UnknownExecutionSpecComputationIsIgnored)
{
    PrepareTwoComputations();
    FlowView->State->TraverseData->Computations[TComputationId("broken")] =
        MakeInputNode(/*epoch*/ 0, TSystemTimestamp(50));
    FlowView->State->ExecutionSpec->PipelineSpec->GetValue()->Computations["unknown"] =
        CreateGenericComputationSpec<TSimpleComputation>();

    JobManager->AggregateTraverseData(FlowView);

    EXPECT_EQ(GetInputWatermark(FlowView, TComputationId("healthy")), TSystemTimestamp(100));
    EXPECT_EQ(GetInputWatermark(FlowView, TComputationId("broken")), TSystemTimestamp(50));
    EXPECT_FALSE(FlowView->State->TraverseData->Computations.contains(TComputationId("unknown")));
}

////////////////////////////////////////////////////////////////////////////////

class TInputSystemWatermarkTest
    : public TJobManagerTest
{
public:
    void PreparePipeline(bool windowWatermarks = false)
    {
        auto spec = New<TPipelineSpec>();
        auto producerSpec = CreateGenericComputationSpec<TSimpleComputation>();
        producerSpec->InputStreamIds.clear();
        producerSpec->KeyVisitorStreams["source"] = New<TKeyVisitorStreamSpec>();
        producerSpec->OutputStreamIds.insert("stream");
        producerSpec->StreamsDependency["stream"] = {"source"};
        spec->Computations["producer"] = std::move(producerSpec);

        auto consumerSpec = CreateGenericComputationSpec<TSimpleComputation>();
        consumerSpec->InputStreamIds = {"stream"};
        if (windowWatermarks) {
            consumerSpec->OutputStreamIds = {"result"};
            consumerSpec->StreamsDependency["result"] = {"stream"};
            auto slow = CreateGenericComputationSpec<TSimpleComputation>();
            slow->InputStreamIds = {"stream"};
            slow->OutputStreamIds = {"slow_result"};
            slow->StreamsDependency["slow_result"] = {"stream"};
            spec->Computations["slow"] = std::move(slow);
        }
        spec->Computations["consumer"] = std::move(consumerSpec);

        auto dynamicSpec = New<TDynamicPipelineSpec>();
        dynamicSpec->JobManager->AsyncBalancing = false;
        spec->ExperimentalProgressMode = windowWatermarks ? EProgressMode::InflightWindows : EProgressMode::Traverse;
        for (const auto& [computationId, _] : spec->Computations) {
            dynamicSpec->Computations[computationId] = New<TDynamicComputationSpec>();
            dynamicSpec->Computations[computationId]->Parameters->AddChild(
                "desired_partition_count",
                NYTree::ConvertToNode(2u));
        }

        Prepare(spec, dynamicSpec);
        FlowView->State->CurrentTimestamp = TSystemTimestamp(1000);
        FlowView->State->StartMutation();
        JobManager->DoPartitioning(FlowView);
    }

    std::vector<TPartitionId> CreateJobsForPartitions()
    {
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        std::vector<TPartitionId> ids;
        for (const auto& [partitionId, _] : layout->Partitions) {
            ids.push_back(partitionId);
        }
        for (const auto& partitionId : ids) {
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->PartitionId = partitionId;
            layout->CreateJob(job);
        }
        FlowView->State->CommitMutation();
        FlowView->State->StartMutation();
        return ids;
    }

    void SetPartitionTraverseData(
        const TComputationId& computationId,
        const std::vector<i64>& epochs,
        const std::vector<TSystemTimestamp>& watermarks)
    {
        std::vector<TPartitionId> partitionIds;
        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            if (partition->ComputationId == computationId) {
                partitionIds.push_back(partitionId);
            }
        }
        Sort(partitionIds);

        ASSERT_EQ(partitionIds.size(), epochs.size());
        ASSERT_EQ(partitionIds.size(), watermarks.size());

        for (size_t index = 0; index < partitionIds.size(); ++index) {
            const auto& partitionId = partitionIds[index];
            auto node = New<TNodeTraverseData>();
            const auto& extendedSpec = GetOrCrash(
                FlowView->State->ExecutionSpec->ExtendedPipelineSpec->GetValue()->Computations,
                computationId);
            for (const auto& streamId : extendedSpec->AllStreamIds) {
                auto stream = New<TStreamTraverseData>();
                stream->Epoch = epochs[index];
                stream->SystemWatermark = watermarks[index];
                stream->EventWatermark = watermarks[index];
                node->Streams[streamId] = std::move(stream);
            }

            auto status = New<TPartitionJobStatus>();
            status->LastTraverseData = TTraverseSnapshot::FromNode(*node);
            FlowView->Feedback->PartitionJobStatuses[partitionId] = std::move(status);
        }
    }

    TSystemTimestamp GetComputationStreamWatermark(
        const TComputationId& computationId,
        const TStreamId& streamId)
    {
        return GetOrCrash(
            GetOrCrash(FlowView->State->TraverseData->Computations, computationId)->Streams,
            streamId)
            ->SystemWatermark;
    }
};

TEST_F(TInputSystemWatermarkTest, RestoresConsumerWatermarksFromTraverseBeforeFirstReport)
{
    PreparePipeline(/*windowWatermarks*/ true);
    FlowView->State->CommitMutation();
    const TStreamId stream("stream");
    const TComputationId consumer("consumer");
    const TComputationId slow("slow");

    auto committed = FlowView->CopyPtr();
    committed->State = FlowView->State->Clone();
    auto oldSpec = committed->State->ExecutionSpec->PipelineSpec->GetValue();
    oldSpec->ExperimentalProgressMode = EProgressMode::Traverse;
    auto& oldSlow = GetOrCrash(oldSpec->Computations, slow);
    oldSlow->InputStreamIds.clear();
    oldSlow->KeyVisitorStreams[stream] = New<TKeyVisitorStreamSpec>();

    const auto& traverse = committed->State->TraverseData;
    for (const auto& computationId : {consumer, slow}) {
        auto node = New<TNodeTraverseData>();
        auto saved = MakeCompletedStreamTraverseData(17, TSystemTimestamp(300), TSystemTimestamp(250));
        node->Streams.emplace(stream, std::move(saved));
        traverse->Computations.emplace(computationId, std::move(node));
    }
    const auto& state = FlowView->State;
    state->TraverseData->InputSystemWatermark = TSystemTimestamp(100);
    auto published = New<TWatermarkState>();
    published->Streams[stream] = New<TWatermarks>();
    published->Streams[stream]->SystemWatermark = TSystemTimestamp(900);
    state->ExecutionSpec->WatermarkState->TrySetValue(published, TestVersionProvider());
    state->StartMutation();

    JobManager->BeginIteration(committed);
    JobManager->AggregateTraverseData(FlowView, {}, {}, committed->State.Get());

    const auto& restored = GetOrCrash(GetOrCrash(state->Progress->ConsumerInputs, consumer), stream);
    EXPECT_EQ(restored->Progress->SystemWatermark, TSystemTimestamp(300));
    EXPECT_EQ(restored->Progress->EventWatermark, TSystemTimestamp(250));
    EXPECT_EQ(restored->Progress->Epoch, -1);
    EXPECT_EQ(restored->Progress->State, EStreamState::Active);
    EXPECT_EQ(restored->Time, NTransactionClient::NullTimestamp);
    EXPECT_EQ(GetComputationStreamWatermark(consumer, stream), TSystemTimestamp(300));
    EXPECT_EQ(GetComputationStreamWatermark(slow, stream), ZeroSystemTimestamp);
    EXPECT_EQ(GetComputationStreamWatermark("producer", stream), TSystemTimestamp(900));
    EXPECT_EQ(state->Progress->InputSystemWatermark, TSystemTimestamp(100));
}

TEST_F(TInputSystemWatermarkTest, DrainRequiresEverySourceToSuspendAndEveryOutputToEmpty)
{
    auto spec = New<TPipelineSpec>();
    spec->ExperimentalProgressMode = EProgressMode::InflightWindows;
    auto& producer = spec->Computations["producer"] = CreateGenericComputationSpec<TSimpleComputation>();
    producer->InputStreamIds.clear();
    producer->SourceStreams["input"] = New<TSourceSpec>();
    producer->SourceStreams["input"]->SourceClassName = TypeName<TFailingFutureSource>();
    producer->OutputStreamIds = {"output"};
    producer->StreamsDependency["output"] = {"input"};
    auto dynamicSpec = New<TDynamicPipelineSpec>();
    dynamicSpec->JobManager->AsyncBalancing = false;
    dynamicSpec->Computations["producer"] = New<TDynamicComputationSpec>();
    dynamicSpec->Computations["producer"]->Parameters->AddChild("desired_partition_count", NYTree::ConvertToNode(2u));
    Prepare(spec, dynamicSpec);

    // A future source partition can be suspended while it still has unread data.
    TFutureStreamInflight future;
    future.Bounds.Suspended = true;
    TFailingFutureSourceController::LastInitialized.Lock()->FutureInflight = std::move(future);
    FlowView->State->CurrentTimestamp = TSystemTimestamp(1000);
    FlowView->State->StartMutation();
    JobManager->DoPartitioning(FlowView);
    const auto& execution = FlowView->State->ExecutionSpec;
    const auto& layout = execution->Layout;
    const auto ids = CreateJobsForPartitions();
    ASSERT_GT(ids.size(), 1u);
    const auto first = ids.front();
    auto publish = [&] (bool suspended, bool empty) {
        TJobInflightPoints batch;
        for (const auto& [partitionId, partition] : layout->Partitions) {
            if (partition->State == EPartitionState::Completed) {
                continue;
            }
            auto& feedback = FlowView->Feedback->PartitionJobStatuses[partitionId] = New<TPartitionJobStatus>();
            feedback->CurrentJobId = partition->CurrentJobId;
            feedback->CurrentJobStatusUpdateTime = TInstant::Now();
            auto& report = feedback->CurrentJobStatus = New<TJobStatus>();
            ToProto(report->mutable_job_id(), *partition->CurrentJobId);
            report->set_epoch(execution->GetEpoch());
            auto& input = GetOrCreateJobStream(report->mutable_stream_reports(), "input");
            input.mutable_inflight_metrics();
            input.set_system_watermark(900);
            input.set_event_watermark(800);
            GetOrCreateJobStream(report->mutable_stream_reports(), "output").mutable_inflight_metrics();
            auto point = New<TInflightPoint>();
            point->Epoch = report->epoch();
            point->CommitTimestamp = NTransactionClient::TTimestamp(JobManagerContext->TimeProvider->GenerateSeqNo());
            point->Bounds["input"].Empty = partitionId == first;
            point->Bounds["input"].Suspended = partitionId != first || suspended;
            point->Bounds["output"].Empty = partitionId != first || empty;
            SetInflightHistory(report.Get(), std::array{point});
            AppendPendingInflightPoints(&batch[*partition->CurrentJobId], {point});
        }
        JobManager->AggregateTraverseData(FlowView, batch);
        JobManager->Commit(FlowView);
        return JobManager->CheckPipelineStopped(FlowView);
    };

    EXPECT_FALSE(publish(/*suspended*/ false, /*empty*/ true));
    EXPECT_TRUE(publish(/*suspended*/ true, /*empty*/ true));
    EXPECT_FALSE(publish(/*suspended*/ true, /*empty*/ false));
    EXPECT_TRUE(publish(/*suspended*/ true, /*empty*/ true));

    // A future partition with no timestamp contributes the current time, as in Traverse.
    const auto& spread = GetOrCrash(FlowView->EphemeralState->StreamTraverseDataMetrics["producer"], TStreamId("input"));
    EXPECT_EQ(spread->SystemWatermarkMinMaxDifference, 100);
    EXPECT_EQ(spread->EventWatermarkMinMaxDifference, 200);

    for (const auto& partitionId : ids) {
        layout->UpdatePartition(partitionId, EPartitionState::Completed, execution->GetEpoch(), TInstant::Now());
    }
    FlowView->State->CommitMutation();
    FlowView->State->StartMutation();
    EXPECT_TRUE(publish(/*suspended*/ true, /*empty*/ true));
    EXPECT_EQ(FlowView->State->Progress->UnitedSourceStream->Progress->State, EStreamState::Drained);
    EXPECT_FALSE(FlowView->State->Progress->UnitedSourceStream->Bounds.Empty);
}

TEST_F(TInputSystemWatermarkTest, PublishesCommitPointsWithIndependentPartitionTimes)
{
    PreparePipeline(/*windowWatermarks*/ true);
    const auto& execution = FlowView->State->ExecutionSpec;
    const auto& layout = execution->Layout;
    const auto ids = CreateJobsForPartitions();
    const auto epoch = execution->GetEpoch();
    for (const auto& [partitionId, partition] : layout->Partitions) {
        auto feedback = New<TPartitionJobStatus>();
        feedback->CurrentJobId = partition->CurrentJobId;
        feedback->CurrentJobStatusUpdateTime = TInstant::Now();
        feedback->CurrentJobStatus = New<TJobStatus>();
        auto& report = feedback->CurrentJobStatus;
        ToProto(report->mutable_job_id(), *partition->CurrentJobId);
        report->set_epoch(epoch);
        for (const auto& streamId : GetOrCrash(execution->ExtendedPipelineSpec->GetValue()->Computations, partition->ComputationId)->AllStreamIds) {
            GetOrCreateJobStream(report->mutable_stream_reports(), streamId.Underlying()).mutable_inflight_metrics();
        }
        FlowView->Feedback->PartitionJobStatuses[partitionId] = std::move(feedback);
    }

    struct TClock : public TFakeTimeProvider
    {
        ui64 Now = 46;

        TFuture<TGlobalUniqueSeqNo> GenerateGlobalUniqueSeqNo() const override
        {
            auto t = NTransactionClient::TimestampFromUnixTime(Now);
            return MakeFuture<TGlobalUniqueSeqNo>({TSystemTimestamp(Now), TUniqueSeqNo(t.Underlying())});
        }
    };

    auto clock = New<TClock>();
    JobManagerContext->TimeProvider = clock;
    auto timestamp = [] (ui64 second, ui64 counter = 0) {
        auto result = NTransactionClient::TimestampFromUnixTime(second);
        result.Underlying() += counter;
        return result;
    };
    THashMap<TComputationId, std::vector<TPartitionId>> partitions;
    for (const auto& partitionId : ids) {
        partitions[GetOrCrash(layout->Partitions, partitionId)->ComputationId].push_back(partitionId);
    }
    TJobInflightPoints batch;
    auto add = [&] (
        TComputationId computation,
        int index,
        ui64 second,
        ui64 event,
        EStreamState streamState = EStreamState::Active) {
        const auto& partitionId = GetOrCrash(partitions, computation).at(index);
        auto point = New<TInflightPoint>();
        point->Epoch = execution->GetEpoch();
        point->CommitTimestamp = timestamp(second, 17);
        auto& report = GetOrCrash(FlowView->Feedback->PartitionJobStatuses, partitionId)->CurrentJobStatus;
        for (const auto& localId : GetOrCrash(execution->ExtendedPipelineSpec->GetValue()->Computations, computation)->AllStreamIds) {
            auto& bounds = point->Bounds[localId];
            bounds.MinEventTimestamp = TSystemTimestamp(event);
            bounds.Empty = streamState == EStreamState::Completed || (streamState == EStreamState::Drained && localId == TStreamId("stream"));
            bounds.Suspended = streamState >= EStreamState::Drained && localId == TStreamId("source");
        }
        SetInflightHistory(report.Get(), std::array{point});
        batch[*GetOrCrash(layout->Partitions, partitionId)->CurrentJobId].push_back({std::move(point)});
    };
    auto publish = [&] {
        JobManager->AggregateTraverseData(FlowView, batch);
        JobManager->UpdateInputStreamsTraverse(FlowView);
        JobManager->UpdateWatermarkState(FlowView);
        JobManager->Commit(FlowView);
        batch.clear();
        ++clock->Now;
        return execution->WatermarkState->GetValue();
    };

    auto published = New<TWatermarkState>();
    auto previous = New<TWatermarks>();
    previous->EventWatermark = TSystemTimestamp(4);
    previous->SystemWatermark = TSystemTimestamp(6);
    published->Streams.emplace(TStreamId("result"), std::move(previous));
    execution->WatermarkState->TrySetValue(published, JobManagerContext->VersionProvider);

    add("consumer", 0, 40, 200);
    add("consumer", 1, 40, 200);
    add("consumer", 1, 45, 200);
    auto withoutParent = publish();
    EXPECT_EQ(withoutParent->GetEventWatermark("result"), TSystemTimestamp(4));
    EXPECT_EQ(withoutParent->GetSystemWatermark("result"), TSystemTimestamp(40));
    EXPECT_EQ(GetOrCrash(FlowView->State->Progress->Streams, TStreamId("result"))->Time, timestamp(45, 17));

    clock->Now = 106;
    add("consumer", 1, 105, 200);

    add("producer", 0, 30, 25);
    add("producer", 0, 100, 90);
    add("producer", 1, 20, 15);
    add("producer", 1, 50, 45);
    // A failed iteration discards its view and replays the same points.
    auto failedView = FlowView->CopyPtr();
    failedView->State = FlowView->State->Clone();
    failedView->State->StartMutation();
    JobManager->AggregateTraverseData(failedView, batch);
    auto state = publish();
    EXPECT_EQ(state->GetEventWatermark("stream"), TSystemTimestamp(45));
    EXPECT_EQ(state->GetEventWatermark("result"), TSystemTimestamp(15));

    // Both consumer streams use commits 60 and 105. The producer is read at 60, where its event bound is 25.
    // Selecting the consumer input again at 60 would pick 45 for partition 1 and yield 15 instead.
    add("consumer", 0, 60, 200);
    EXPECT_EQ(publish()->GetEventWatermark("result"), TSystemTimestamp(25));
    add("consumer", 0, 105, 200);
    EXPECT_EQ(publish()->GetEventWatermark("result"), TSystemTimestamp(45));
    add("producer", 1, 70, 65);
    EXPECT_EQ(publish()->GetEventWatermark("result"), TSystemTimestamp(65));

    const auto& firstProducer = GetOrCrash(partitions, TComputationId("producer")).front();
    auto& waiting = GetOrCrash(FlowView->Feedback->PartitionJobStatuses, firstProducer)->CurrentJobStatus;
    waiting->mutable_inflight_history(0)->set_commit_timestamp(timestamp(107, 17).Underlying());
    // The current heartbeat identifies a commit whose delta is missing. The old event
    // witness still bounds the child and covers its epoch for drain. GC waits for confirmation.
    EXPECT_EQ(publish()->GetEventWatermark("result"), TSystemTimestamp(65));
    const auto& incomplete = GetOrCrash(FlowView->State->Progress->Streams, TStreamId("stream"));
    EXPECT_EQ(incomplete->Time, timestamp(100, 17));
    EXPECT_EQ(incomplete->Progress->Epoch, epoch);
    EXPECT_EQ(incomplete->Progress->State, EStreamState::Active);

    // An older event witness remains admissible after a missing intermediate delta.
    clock->Now = 111;
    add("producer", 0, 110, 101, EStreamState::Completed);
    add("producer", 1, 110, 102, EStreamState::Drained);
    state = publish();
    EXPECT_EQ(state->GetEventWatermark("stream"), TSystemTimestamp(101));
    EXPECT_EQ(state->GetEventWatermark("result"), TSystemTimestamp(65));
    EXPECT_EQ(GetOrCrash(FlowView->State->Progress->Streams, TStreamId("result"))->Progress->State, EStreamState::Active);

    add("consumer", 0, 110, 200, EStreamState::Completed);
    add("consumer", 1, 110, 200, EStreamState::Completed);
    state = publish();
    EXPECT_EQ(state->GetEventWatermark("result"), TSystemTimestamp(101));
    EXPECT_EQ(GetOrCrash(FlowView->State->Progress->Streams, TStreamId("stream"))->Progress->State, EStreamState::Drained);
    EXPECT_EQ(GetOrCrash(FlowView->State->Progress->Streams, TStreamId("result"))->Progress->State, EStreamState::Drained);

    // A subscriber that has yet to report its first full set still needs the old producer points.
    add("slow", 0, 40, 200);
    EXPECT_EQ(publish()->GetEventWatermark("slow_result"), ZeroSystemTimestamp);
    clock->Now = 1300;
    add("slow", 1, 40, 200);
    EXPECT_EQ(publish()->GetEventWatermark("slow_result"), TSystemTimestamp(15));
    EXPECT_EQ(FlowView->State->Progress->UnitedOutputStream->Time, timestamp(40, 17));
    EXPECT_EQ(FlowView->State->Progress->UnitedTimerStream->Time, NTransactionClient::NullTimestamp);
    const auto& nodes = FlowView->State->TraverseData->Computations;
    auto inputWatermark = [&] (const TComputationId& id) {
        return GetOrCrash(GetOrCrash(nodes, id)->Streams, TStreamId("stream"))->EventWatermark;
    };
    EXPECT_EQ(inputWatermark("consumer"), TSystemTimestamp(101));
    EXPECT_EQ(inputWatermark("slow"), TSystemTimestamp(15));
    EXPECT_EQ(FlowView->State->Progress->InputSystemWatermark, TSystemTimestamp(40));

    add("slow", 0, 110, 200);
    add("slow", 1, 110, 200);
    waiting->mutable_inflight_history(0)->set_commit_timestamp(timestamp(111, 17).Underlying());
    publish();
    EXPECT_EQ(FlowView->State->Progress->InputSystemWatermark, TSystemTimestamp(40));
    add("producer", 0, 111, 101, EStreamState::Completed);
    publish();
    EXPECT_EQ(FlowView->State->Progress->InputSystemWatermark, TSystemTimestamp(110));

    // On a persistence retry the same owner reports another empty commit in the same epoch.
    auto prepareRetry = [&] {
        auto retryView = FlowView->CopyPtr();
        retryView->State = FlowView->State->Clone();
        retryView->State->StartMutation();
        JobManager->AggregateTraverseData(retryView, {});
    };
    prepareRetry();
    auto& fresh = GetOrCrash(FlowView->Feedback->PartitionJobStatuses, firstProducer)->CurrentJobStatus;
    fresh = New<TJobStatus>(*fresh);
    fresh->mutable_inflight_history(0)->set_commit_timestamp(timestamp(112, 17).Underlying());
    publish();
    EXPECT_EQ(GetOrCrash(FlowView->State->Progress->Streams, TStreamId("result"))->Progress->State, EStreamState::Drained);
    EXPECT_EQ(FlowView->State->Progress->InputSystemWatermark, TSystemTimestamp(110));

    add("slow", 0, 115, 200, EStreamState::Completed);
    add("slow", 1, 115, 200, EStreamState::Completed);
    publish();
    ASSERT_TRUE(JobManager->CheckPipelineStopped(FlowView));

    // A new record revokes the old empty output all the way through the consumer input.
    prepareRetry();
    fresh = New<TJobStatus>(*fresh);
    auto changed = DecodeInflightPoint(*fresh, fresh->inflight_history(0));
    changed->CommitTimestamp = timestamp(116, 17);
    changed->Bounds["stream"].Empty = false;
    SetInflightHistory(fresh.Get(), std::array{changed});
    publish();
    EXPECT_FALSE(JobManager->CheckPipelineStopped(FlowView));
    EXPECT_EQ(GetOrCrash(FlowView->State->Progress->Streams, TStreamId("result"))->Progress->State, EStreamState::Active);

    add("producer", 0, 117, 101, EStreamState::Completed);
    publish();
    ASSERT_TRUE(JobManager->CheckPipelineStopped(FlowView));

    // A fresh report without a point revokes drain even if the attempt being retried had complete coverage.
    prepareRetry();
    auto withPoint = fresh;
    fresh = New<TJobStatus>(*fresh);
    SetInflightHistory(fresh.Get(), {});
    publish();
    EXPECT_FALSE(JobManager->CheckPipelineStopped(FlowView));

    fresh = std::move(withPoint);
    publish();
    EXPECT_TRUE(JobManager->CheckPipelineStopped(FlowView));

    const auto& completed = GetOrCrash(partitions, TComputationId("producer")).front();
    layout->UpdatePartition(completed, EPartitionState::Completed, epoch, TInstant::Now());
    FlowView->State->CommitMutation();
    FlowView->State->StartMutation();
    add("consumer", 0, 120, 200);
    EXPECT_EQ(publish()->GetEventWatermark("result"), TSystemTimestamp(101));
    EXPECT_EQ(GetOrCrash(FlowView->State->Progress->Streams, TStreamId("stream"))->Progress->State, EStreamState::Active);
}

class TWindowScanTestInvoker
    : public TInvokerWrapper<false>
{
public:
    std::atomic<int> Executed = 0;

    explicit TWindowScanTestInvoker(IInvokerPtr invoker)
        : TInvokerWrapper<false>(std::move(invoker))
    { }

    using TInvokerWrapper<false>::Invoke;

    void Invoke(TClosure callback) override
    {
        auto caller = NConcurrency::GetCurrentFiberId();
        UnderlyingInvoker_->Invoke(BIND([this, this_ = MakeStrong(this), caller, callback = std::move(callback)] {
            EXPECT_EQ(GetCurrentInvoker(), UnderlyingInvoker_.Get());
            EXPECT_NE(NConcurrency::GetCurrentFiberId(), caller);
            ++Executed;
            callback.Run();
        }));
    }
};

TEST_F(TJobManagerTest, ParallelWindowScansMatchSerialObservationsAndPublishedStatus)
{
    constexpr int PartitionCount = 512;
    constexpr int StreamCount = 256;
    auto spec = New<TPipelineSpec>();
    for (const auto& computationId : {TComputationId("left"), TComputationId("right")}) {
        auto computation = CreateGenericComputationSpec<TSimpleComputation>();
        computation->InputStreamIds.clear();
        computation->KeyVisitorStreams["visitor"] = New<TKeyVisitorStreamSpec>();
        for (int stream = 1; stream < StreamCount; ++stream) {
            computation->OutputStreamIds.insert(TStreamId(Format("%v_%v", computationId, stream)));
        }
        spec->Computations.emplace(computationId, std::move(computation));
    }
    Prepare(spec, New<TDynamicPipelineSpec>());
    const auto& execution = FlowView->State->ExecutionSpec;
    const auto& extended = execution->ExtendedPipelineSpec->GetValue()->Computations;
    FlowView->State->CurrentTimestamp = TSystemTimestamp(1000);
    FlowView->State->StartMutation();

    // Completed owners retain their layout ranges but allocate no job report or per-stream data.
    const auto ranges = SplitPartitionRangeIntoBuckets(UniversalKeyRange(), PartitionCount);
    ASSERT_EQ(PartitionCount, std::ssize(ranges));
    for (const auto& [computationId, computation] : extended) {
        ASSERT_EQ(StreamCount, std::ssize(computation->AllStreamIds));
        for (int owner = 0; owner < PartitionCount; ++owner) {
            auto partition = New<TPartition>();
            partition->PartitionId = TPartitionId(TGuid::Create());
            partition->ComputationId = computationId;
            partition->State = owner < 2 ? EPartitionState::Executing : EPartitionState::Completed;
            partition->StateEpoch = execution->GetEpoch();
            partition->StateTimestamp = TInstant::Now();
            partition->LowerKey = ranges[owner].Lower;
            partition->UpperKey = ranges[owner].Upper;
            execution->Layout->Partitions.emplace(partition->PartitionId, partition);
            if (owner >= 2) {
                continue;
            }

            auto job = New<TJob>();
            job->PartitionId = partition->PartitionId;
            job->JobId = TJobId(TGuid::Create());
            execution->Layout->CreateJob(job);
            auto& feedback = FlowView->Feedback->PartitionJobStatuses[job->PartitionId] = New<TPartitionJobStatus>();
            auto& report = feedback->CurrentJobStatus = New<TJobStatus>();
            feedback->CurrentJobId = job->JobId;
            ToProto(report->mutable_job_id(), job->JobId);
            auto point = New<TInflightPoint>();
            point->CommitTimestamp = NTransactionClient::TimestampFromUnixTime(10 + owner);
            point->Bounds.reserve(owner == 0 ? StreamCount : StreamCount * 8);
            int streamIndex = computationId == TComputationId("left") ? 1 : 7;
            for (const auto& stream : computation->AllStreamIds) {
                auto& bounds = point->Bounds[stream];
                bounds.Empty = owner == 0 || streamIndex % 2 == 0;
                bounds.Suspended = owner == 1 || streamIndex % 3 == 0;
                auto& live = GetOrCreateJobStream(report->mutable_stream_reports(), stream.Underlying());
                live.set_system_watermark(streamIndex + owner);
                live.set_event_watermark(streamIndex + 2 * owner);
                live.mutable_inflight_metrics()->set_count(streamIndex + owner);
                ++streamIndex;
            }
            SetInflightHistory(report.Get(), std::array{point});
        }
    }
    FlowView->State->CommitMutation();
    FlowView->State->StartMutation();

    const auto epoch = execution->GetEpoch();
    for (const auto& [_, status] : FlowView->Feedback->PartitionJobStatuses) {
        status->CurrentJobStatusUpdateTime = TInstant::Max();
        status->CurrentJobStatus->set_epoch(epoch);
        status->CurrentJobStatus->mutable_inflight_history(0)->set_epoch(epoch);
    }
    auto storage = New<TStateManagerMock>();
    auto coordinator = New<NPartitioning::TPartitioningCoordinator>(
        JobManager->GetComputationControllers(),
        THashMap<TComputationId, NPartitioning::TComputationConnectorControllers>{},
        spec,
        storage->CreateContext(),
        THashMap<TComputationId, NYson::TYsonString>{},
        TestVersionProvider(),
        NLogging::TLogger("Test"),
        NLogging::TLogger("Test"));
    auto scan = New<TWindowScanTestInvoker>(ThreadPool->GetInvoker("WindowScans"));
    auto checked = BIND([&] {
        auto serial = CollectWindowObservations(FlowView, coordinator.Get(), {});
        ASSERT_TRUE(FlowView->EphemeralState->TraverseUncoveredComputations.empty());
        auto parallel = CollectWindowObservations(FlowView, coordinator.Get(), {}, scan);
        EXPECT_EQ(scan->Executed.load(), 1);
        ASSERT_TRUE(FlowView->EphemeralState->TraverseUncoveredComputations.empty());
        for (const auto& [computationId, computation] : extended) {
            const auto& current = GetOrCrash(parallel.PartitionReports, computationId).Current;
            ASSERT_EQ(std::ssize(current), PartitionCount);
            EXPECT_EQ(current, GetOrCrash(serial.PartitionReports, computationId).Current);
            const auto& jobs = GetOrCrash(parallel.Computations, computationId).JobReports;
            EXPECT_EQ(std::ssize(jobs), 2);
            EXPECT_EQ(jobs, GetOrCrash(serial.Computations, computationId).JobReports);
            for (const auto& stream : computation->AllStreamIds) {
                EXPECT_EQ(
                    GetOrCrash(GetOrCrash(serial.LocalBounds, computationId), stream),
                    GetOrCrash(GetOrCrash(parallel.LocalBounds, computationId), stream));
            }
        }

        auto publish = [&] (const TWindowObservations& observations, const IInvokerPtr& invoker) {
            FlowView->State->TraverseData = New<TPipelineTraverseData>();
            FlowView->State->TraverseData->InputSystemWatermark = TSystemTimestamp(17);
            FlowView->EphemeralState->StreamTraverseDataMetrics.clear();
            FinalizeWindowStatus(FlowView, observations, MakeWindowProgress(), /*previous*/ nullptr, invoker);
            return std::array{
                NYTree::ConvertToNode(FlowView->State->Progress),
                NYTree::ConvertToNode(FlowView->State->TraverseData),
                NYTree::ConvertToNode(FlowView->EphemeralState->StreamTraverseDataMetrics),
            };
        };
        auto expected = publish(serial, nullptr);
        auto actual = publish(parallel, scan);
        EXPECT_EQ(scan->Executed.load(), 2);
        for (int index = 0; index < std::ssize(expected); ++index) {
            EXPECT_TRUE(NYTree::AreNodesEqual(expected[index], actual[index]));
        }

        const auto& [partitionId, feedback] = *FlowView->Feedback->PartitionJobStatuses.begin();
        const auto& computationId = GetOrCrash(execution->Layout->Partitions, partitionId)->ComputationId;
        auto* reports = feedback->CurrentJobStatus->mutable_stream_reports();
        ASSERT_GT(reports->ids_size(), 0);
        ASSERT_EQ(reports->ids(reports->ids_size() - 1), "visitor");
        reports->mutable_ids()->RemoveLast();
        reports->mutable_values()->RemoveLast();
        const auto incomplete = CollectWindowObservations(FlowView, coordinator.Get(), {});
        EXPECT_FALSE(incomplete.PartitionReports.contains(computationId));
        EXPECT_EQ(std::ssize(incomplete.PartitionReports), 1);

        execution->Layout->UpdatePartition(partitionId, EPartitionState::Completed, epoch, TInstant::Now());
        const auto changed = CollectWindowObservations(FlowView, coordinator.Get(), {}, scan);
        EXPECT_TRUE(changed.Computations.empty());
        EXPECT_TRUE(changed.PartitionReports.empty());
        EXPECT_TRUE(changed.LocalBounds.empty());
        EXPECT_EQ(FlowView->EphemeralState->TraverseUncoveredComputations, GetKeySet(extended));
        EXPECT_EQ(scan->Executed.load(), 2);
    }).AsyncVia(JobManagerContext->Invoker)
        .Run();
    NConcurrency::WaitFor(checked)
        .ThrowOnError();
}

TEST_F(TInputSystemWatermarkTest, AddsWorkInFuturePartitionsToPublishedMetrics)
{
    PreparePipeline(/*windowWatermarks*/ true);
    const TComputationId producer("producer");
    const TStreamId stream("stream");
    FlowView->State->Progress = New<TPipelineStatus>();
    const auto& execution = FlowView->State->ExecutionSpec;
    TWindowObservations observations;
    auto& reports = observations.PartitionReports[producer];
    auto partition = New<TJobStatus>();
    for (const auto& streamId : GetOrCrash(execution->ExtendedPipelineSpec->GetValue()->Computations, producer)->AllStreamIds) {
        GetOrCreateJobStream(partition->mutable_stream_reports(), streamId.Underlying()).mutable_inflight_metrics();
    }
    auto* current = GetOrCreateJobStream(partition->mutable_stream_reports(), stream.Underlying()).mutable_inflight_metrics();
    current->set_count(3);
    current->set_byte_size(120);
    reports.Current.emplace(TPartitionId(TGuid::Create()), std::move(partition));
    auto& future = reports.Future[stream];
    future.Metrics = New<TInflightMetrics>();
    future.Metrics->Count = 5;
    future.Metrics->ByteSize = 180;

    auto publish = [&] {
        auto result = MakeWindowProgress();
        const auto metrics = GetOrCrash(GetOrCrash(result.Streams, producer), stream)->InflightMetrics;
        FinalizeWindowStatus(FlowView, observations, result, FlowView->State->Progress);
        EXPECT_EQ(GetOrCrash(FlowView->State->Progress->Streams, stream)->InflightMetrics, metrics);
        return metrics;
    };
    const auto metrics = publish();
    EXPECT_EQ(metrics->Count, 8);
    EXPECT_EQ(metrics->ByteSize, 300);
    EXPECT_EQ(FlowView->State->Progress->UnitedStream->InflightMetrics->Count, 8);
    for (const auto& id : {TComputationId("consumer"), TComputationId("slow")}) {
        const auto& node = GetOrCrash(FlowView->State->TraverseData->Computations, id);
        const auto& input = GetOrCrash(node->Streams, stream)->InflightMetrics;
        EXPECT_EQ(input->Count, 8);
        EXPECT_EQ(input->ByteSize, 300);
    }
    reports.Future.clear();
    const auto updated = publish();
    EXPECT_EQ(updated->Count, 3);
    EXPECT_EQ(updated->ByteSize, 120);
    EXPECT_EQ(metrics->Count, 8);
    EXPECT_EQ(metrics->ByteSize, 300);
}

class TWindowHistoryTest
    : public TInputSystemWatermarkTest
{
protected:
    static constexpr int HistoryLength = 600;

    std::optional<TWindowProgressTracker> Tracker_;
    THashMap<TComputationId, std::vector<TJobId>> Jobs_;
    THashMap<TComputationId, TComputationProgressObservation> Observations_;
    TJobInflightPoints Batch_;

    void SetUp() override
    {
        TInputSystemWatermarkTest::SetUp();
        PreparePipeline(/*windowWatermarks*/ true);
        const auto& execution = FlowView->State->ExecutionSpec;
        Tracker_.emplace(*execution->PipelineSpec->GetValue(), *execution->ExtendedPipelineSpec->GetValue());
        for (const auto& [partitionId, partition] : execution->Layout->Partitions) {
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->PartitionId = partitionId;
            Jobs_[partition->ComputationId].push_back(job->JobId);
            execution->Layout->CreateJob(job);
        }
        FlowView->State->CommitMutation();
        FlowView->State->StartMutation();
    }

    void AddCommit(const TComputationId& computation, ui64 second)
    {
        const auto& execution = FlowView->State->ExecutionSpec;
        const auto& extended = GetOrCrash(execution->ExtendedPipelineSpec->GetValue()->Computations, computation);
        for (const auto job : GetOrCrash(Jobs_, computation)) {
            auto point = New<TInflightPoint>();
            point->Epoch = execution->GetEpoch();
            point->CommitTimestamp = NTransactionClient::TimestampFromUnixTime(second);
            auto& report = Observations_[computation].JobReports[job];
            report = New<TJobStatus>();
            report->set_epoch(point->Epoch);
            for (const auto& stream : extended->AllStreamIds) {
                point->Bounds[stream].MinEventTimestamp = TSystemTimestamp(second);
            }
            SetInflightHistory(report.Get(), std::array{point});
            AppendPendingInflightPoints(&Batch_[job], {point});
        }
    }

    void GrowProducer(int count)
    {
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        auto& jobs = GetOrCrash(Jobs_, TComputationId("producer"));
        while (std::ssize(jobs) < count) {
            auto partition = New<TPartition>();
            partition->PartitionId = TPartitionId(TGuid::Create());
            partition->ComputationId = TComputationId("producer");
            partition->State = EPartitionState::Executing;
            partition->StateTimestamp = TInstant::Seconds(1);
            layout->CreatePartition(partition);
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->PartitionId = partition->PartitionId;
            layout->CreateJob(job);
            jobs.push_back(job->JobId);
        }
    }

    TWindowProgressResult Process(ui64 second)
    {
        auto result = Tracker_->Process(*FlowView->State, Batch_, Observations_, NTransactionClient::TimestampFromUnixTime(second));
        Tracker_->Commit();
        Batch_.clear();
        return result;
    }

    TStreamProgressPtr QueryProducerFromSlowSubscriber(ui64 second)
    {
        AddCommit("slow", second);
        const auto result = Process(HistoryLength + second);
        return GetOrCrash(GetOrCrash(result.Streams, TComputationId("slow")), TStreamId("slow_result"))->Progress;
    }
};

TEST(TPendingInflightPointsTest, ThinsAcrossHeartbeatBoundaries)
{
    TPendingInflightPoints pending;
    std::vector<TInflightPointPtr> heartbeat;
    auto previous = New<TInflightPoint>();
    previous->CommitTimestamp = NTransactionClient::NullTimestamp;
    for (int index = 0; index < 256; ++index) {
        auto point = New<TInflightPoint>();
        point->CommitTimestamp = NTransactionClient::TTimestamp(1 + index * index);
        heartbeat.push_back(point);
        AppendPendingInflightPoints(&pending, {nullptr, previous, point, point});
        previous = std::move(point);
    }
    TPendingInflightPoints single;
    AppendPendingInflightPoints(&single, heartbeat);
    AppendPendingInflightPoints(&pending, heartbeat);

    ASSERT_EQ(single.size(), pending.size());
    ASSERT_EQ(pending.size(), 22u);
    EXPECT_EQ(pending.front().Point, heartbeat.front());
    EXPECT_EQ(pending.back().Point, heartbeat.back());
    for (int index = 0; index < std::ssize(pending); ++index) {
        const auto& sample = pending[index];
        ASSERT_GE(sample.Index, 0);
        ASSERT_LT(sample.Index, std::ssize(heartbeat));
        EXPECT_EQ(sample.Point, heartbeat[sample.Index]);
        EXPECT_EQ(sample.Point, single[index].Point);
    }
    EXPECT_EQ(pending[1].Index, 64);
    EXPECT_EQ(pending[pending.size() - 2].Index, 254);
}

TEST(TPendingInflightPointsTest, AcceptsNonoverlappingHeartbeats)
{
    TPendingInflightPoints pending;
    auto append = [&] (std::initializer_list<ui64> timestamps) {
        std::vector<TInflightPointPtr> points;
        for (auto timestamp : timestamps) {
            auto point = New<TInflightPoint>();
            point->CommitTimestamp = NTransactionClient::TTimestamp(timestamp);
            points.push_back(std::move(point));
        }
        AppendPendingInflightPoints(&pending, points);
    };

    append({10, 11});
    append({});
    append({12});
    append({15, 16});
    append({15, 16});
    append({16, 17});
    append({21, 22});
    std::vector<ui64> received;
    for (const auto& [point, _] : pending) {
        received.push_back(point->CommitTimestamp.Underlying());
    }
    EXPECT_THAT(received, ::testing::ElementsAre(10, 12, 15, 16, 17, 21, 22));
}

TEST_F(TInputSystemWatermarkTest, UsesLastKnownSourcePointAcrossMissingCommits)
{
    const TComputationId sourceId("source");
    const TComputationId earlyId("early");
    const TComputationId lateId("late");
    const TStreamId output("stream");
    auto spec = New<TPipelineSpec>();
    auto& source = spec->Computations[sourceId] = New<TComputationSpec>();
    source->SourceStreams["queue"] = New<TSourceSpec>();
    source->OutputStreamIds.insert(output);
    source->StreamsDependency[output] = {"queue"};
    auto generator = source->WatermarkStrategy->WatermarkGenerator = New<TWatermarkGeneratorSpec>();
    generator->OutOfOrdernessBound = TDuration::Zero();
    generator->IdlePartitions = New<TIdlePartitionsSpec>();
    generator->IdlePartitions->MaxRatio = 1;
    for (const auto& computationId : {earlyId, lateId}) {
        spec->Computations[computationId] = New<TComputationSpec>();
        spec->Computations[computationId]->InputStreamIds.insert(output);
    }

    const auto extended = BuildExtendedPipelineSpec(spec);
    const auto& state = FlowView->State;
    const auto& execution = state->ExecutionSpec;
    execution->PipelineSpec->TrySetValue(spec, TestVersionProvider());
    execution->ExtendedPipelineSpec->TrySetValue(extended, TestVersionProvider());
    THashMap<TComputationId, TJobId> jobs;
    THashMap<TComputationId, TComputationProgressObservation> observations;
    state->StartMutation();
    for (const auto& [computationId, _] : spec->Computations) {
        auto partition = New<TPartition>();
        partition->PartitionId = TPartitionId(TGuid::Create());
        partition->ComputationId = computationId;
        partition->State = EPartitionState::Executing;
        partition->StateTimestamp = TInstant::Now();
        auto& observed = observations[computationId];
        if (computationId == sourceId) {
            partition->SourceKey = MakeKey(0u);
            observed.Groups.emplace(*partition->SourceKey, TAvailabilityGroupOrigin{"queue", "group"});
        }
        execution->Layout->CreatePartition(partition);
        auto job = New<TJob>();
        job->JobId = TJobId(TGuid::Create());
        job->PartitionId = partition->PartitionId;
        execution->Layout->CreateJob(job);
        jobs.emplace(computationId, job->JobId);
        observed.JobReports[job->JobId] = New<TJobStatus>();
    }
    state->CommitMutation();
    state->StartMutation();

    TWindowProgressTracker tracker(*spec, *extended);
    TJobInflightPoints batch;
    auto process = [&] (ui64 now) {
        return tracker.Process(*state, batch, observations, NTransactionClient::TimestampFromUnixTime(now));
    };
    auto add = [&] (const TComputationId& computationId, ui64 second, bool idle = false, bool delivered = true) {
        auto point = New<TInflightPoint>();
        point->Epoch = execution->GetEpoch();
        point->CommitTimestamp = NTransactionClient::TimestampFromUnixTime(second);
        if (idle) {
            point->IdleTimestamp = TSystemTimestamp(100);
        }
        for (const auto& stream : GetOrCrash(extended->Computations, computationId)->AllStreamIds) {
            point->Bounds[stream].MinEventTimestamp = computationId == sourceId ? TSystemTimestamp(20) : InfinitySystemTimestamp;
        }
        const auto& job = GetOrCrash(jobs, computationId);
        const auto& report = GetOrCrash(GetOrCrash(observations, computationId).JobReports, job);
        report->set_epoch(point->Epoch);
        if (delivered) {
            auto heartbeat = ExtractInflightHistory(report.Get());
            heartbeat.push_back(point);
            AppendPendingInflightPoints(&batch[job], heartbeat);
        }
        SetInflightHistory(report.Get(), std::array{point});
    };
    auto event = [&] (const TWindowProgressResult& result, const TComputationId& computationId) {
        return GetOrCrash(GetOrCrash(result.Streams, computationId), output)->Progress->EventWatermark;
    };

    process(1);
    tracker.Commit();
    constexpr int FirstSkipped = 202;
    constexpr int Newest = 212;
    for (int second = 200; second <= Newest; second += 2) {
        add(sourceId, second, /*idle*/ second == FirstSkipped - 2);
    }
    add(earlyId, FirstSkipped - 1);
    add(lateId, FirstSkipped);
    for (int attempt = 0; attempt < 2; ++attempt) {
        const auto raw = process(Newest + 1);
        EXPECT_EQ(event(raw, earlyId), TSystemTimestamp(100));
        EXPECT_EQ(event(raw, lateId), TSystemTimestamp(100));
        EXPECT_EQ(event(raw, sourceId), TSystemTimestamp(20));
    }
    tracker.Commit();
    batch.clear();

    // The slow reader still sees the last retained idle commit. The other reaches the retained commit.
    add(earlyId, FirstSkipped + 1);
    add(lateId, Newest);
    const auto compacted = process(Newest + 2);
    EXPECT_EQ(event(compacted, earlyId), TSystemTimestamp(100));
    EXPECT_EQ(event(compacted, lateId), TSystemTimestamp(20));
    tracker.Commit();
    batch.clear();

    // A worker sampled the resumed source in a lost heartbeat. Its next heartbeat
    // starts after the idle commit, either in the same or the next controller batch.
    for (bool separateBatches : {false, true}) {
        const ui64 idle = separateBatches ? 800 : 700;
        add(sourceId, idle, /*idle*/ true);
        if (separateBatches) {
            process(idle + 1);
            tracker.Commit();
            batch.clear();
        }
        add(sourceId, idle + 2, /*idle*/ false, /*delivered*/ false);
        add(sourceId, idle + 4, /*idle*/ false, /*delivered*/ false);
        add(sourceId, idle + 6);
        add(earlyId, idle + 3);
        add(lateId, idle);
        for (int attempt = 0; attempt < 2; ++attempt) {
            const auto result = process(idle + 7);
            EXPECT_EQ(event(result, earlyId), TSystemTimestamp(100));
            EXPECT_EQ(event(result, lateId), TSystemTimestamp(100));
            EXPECT_EQ(event(result, sourceId), TSystemTimestamp(20));
        }
        tracker.Commit();
        batch.clear();
        add(lateId, idle + 6);
        EXPECT_EQ(event(process(idle + 8), lateId), TSystemTimestamp(20));
        tracker.Commit();
        batch.clear();
    }
}

TEST_F(TWindowHistoryTest, IndexedCompactionUsesLastRetainedPointAcrossThinnedCommits)
{
    constexpr int FirstSkipped = 202;
    constexpr int Newest = 212;
    for (int second = 200; second <= Newest; second += 2) {
        AddCommit("producer", second);
    }
    AddCommit("slow", FirstSkipped - 1);
    Process(Newest);
    EXPECT_EQ(QueryProducerFromSlowSubscriber(FirstSkipped)->EventWatermark, TSystemTimestamp(FirstSkipped - 2));
    EXPECT_EQ(QueryProducerFromSlowSubscriber(FirstSkipped + 1)->EventWatermark, TSystemTimestamp(FirstSkipped - 2));
    EXPECT_EQ(QueryProducerFromSlowSubscriber(Newest)->EventWatermark, TSystemTimestamp(Newest));
}

TEST_F(TWindowHistoryTest, LateCommitUpdatesOpenCutsAndFutureAggregates)
{
    AddCommit("producer", 700);
    AddCommit("consumer", 703);
    AddCommit("slow", 707);
    auto check = [&] (ui64 now, ui64 producer, ui64 later) {
        const auto result = Process(now);
        const auto watermark = [&] (TComputationId computationId, TStreamId stream) {
            return GetOrCrash(GetOrCrash(result.Streams, computationId), stream)->Progress->EventWatermark;
        };
        EXPECT_EQ(watermark("producer", "stream"), TSystemTimestamp(producer));
        EXPECT_EQ(watermark("consumer", "result"), TSystemTimestamp(700));
        EXPECT_EQ(watermark("slow", "slow_result"), TSystemTimestamp(later));
    };
    check(708, 700, 700);
    AddCommit("producer", 706);
    check(709, 706, 706);
    check(750, 706, 706);

    // Cut 707 is now sealed. The late commit participates in subsequent aggregates.
    AddCommit("producer", 707);
    check(751, 707, 706);
    AddCommit("slow", 752);
    check(753, 707, 707);
}

TEST_F(TWindowHistoryTest, PublishesOldestOwnerEpochThroughJobManager)
{
    const auto& execution = FlowView->State->ExecutionSpec;
    const auto epoch = execution->GetEpoch();
    const TComputationId producer("producer");
    for (const auto& [computation, _] : Jobs_) {
        AddCommit(computation, 1);
    }
    auto producerEpoch = epoch;
    for (const auto& [partitionId, partition] : execution->Layout->Partitions) {
        const auto& report = GetOrCrash(Observations_[partition->ComputationId].JobReports, *partition->CurrentJobId);
        ToProto(report->mutable_job_id(), *partition->CurrentJobId);
        if (partition->ComputationId == producer) {
            report->set_epoch(--producerEpoch);
        }
        const auto& point = Batch_[*partition->CurrentJobId].back().Point;
        point->Epoch = report->epoch();
        point->CommitTimestamp = NTransactionClient::TTimestamp(1);
        for (auto& [stream, bounds] : point->Bounds) {
            bounds.Empty = true;
            GetOrCreateJobStream(report->mutable_stream_reports(), stream.Underlying()).mutable_inflight_metrics();
        }
        SetInflightHistory(report.Get(), std::array{point});
        auto& feedback = FlowView->Feedback->PartitionJobStatuses[partitionId] = New<TPartitionJobStatus>();
        feedback->CurrentJobId = partition->CurrentJobId;
        feedback->CurrentJobStatus = report;
        feedback->CurrentJobStatusUpdateTime = TInstant::Now();
    }
    JobManager->AggregateTraverseData(FlowView, Batch_);
    const auto& progress = FlowView->State->Progress;
    EXPECT_EQ(GetOrCrash(progress->Streams, TStreamId("result"))->Progress->Epoch, epoch - 2);
    EXPECT_EQ(progress->UnitedStream->Progress->Epoch, epoch - 2);
    EXPECT_FALSE(JobManager->CheckPipelineStopped(FlowView));
}

TEST_F(TWindowHistoryTest, DrainWaitsForCurrentEpochAlongTheParentChain)
{
    const auto epoch = FlowView->State->ExecutionSpec->GetEpoch();
    const auto streamState = [&] (ui64 now) {
        const auto result = Process(now);
        return GetOrCrash(GetOrCrash(result.Streams, TComputationId("consumer")), TStreamId("result"))->Progress;
    };
    auto addEmptyCommit = [&] (TComputationId computation, ui64 second) {
        AddCommit(computation, second);
        for (const auto& job : GetOrCrash(Jobs_, computation)) {
            for (auto& [_, bounds] : Batch_[job].back().Point->Bounds) {
                bounds.Empty = true;
            }
        }
    };
    addEmptyCommit("consumer", 707);
    EXPECT_EQ(streamState(707)->Epoch, -1);
    addEmptyCommit("slow", 703);
    addEmptyCommit("producer", 700);
    const auto& job = GetOrCrash(Jobs_, TComputationId("producer")).front();
    Batch_[job].back().Point->Epoch = epoch - 1;
    const auto waiting = streamState(710);
    EXPECT_EQ(waiting->Epoch, epoch - 1);
    EXPECT_EQ(waiting->State, EStreamState::Active);

    addEmptyCommit("producer", 706);
    // The report is newer than the points that cover the parent's cut.
    auto& report = Observations_[TComputationId("producer")].JobReports[job];
    auto later = DecodeInflightPoint(*report, report->inflight_history(0));
    later->CommitTimestamp = NTransactionClient::TimestampFromUnixTime(708);
    SetInflightHistory(report.Get(), std::array{later});
    const auto covered = streamState(711);
    EXPECT_EQ(covered->Epoch, epoch);
    EXPECT_EQ(covered->State, EStreamState::Completed);

    // The parent has advanced but the slow subscriber still reads the archived cut at 703.
    const auto result = Process(750);
    const auto& slow = GetOrCrash(GetOrCrash(result.Streams, TComputationId("slow")), TStreamId("slow_result"));
    EXPECT_EQ(slow->Progress->Epoch, epoch - 1);
    addEmptyCommit("slow", 708);
    const auto advanced = Process(751);
    EXPECT_EQ(GetOrCrash(GetOrCrash(advanced.Streams, TComputationId("slow")), TStreamId("slow_result"))->Progress->Epoch, epoch);
}

TEST_F(TWindowHistoryTest, RequiresCurrentWatermarkOnEveryParent)
{
    const auto& execution = FlowView->State->ExecutionSpec;
    auto spec = CloneYsonStruct(execution->PipelineSpec->GetValue());
    auto& slow = GetOrCrash(spec->Computations, TComputationId("slow"));
    slow->InputStreamIds = {"result"};
    slow->StreamsDependency["slow_result"] = {"result"};
    auto extended = BuildExtendedPipelineSpec(spec);
    execution->PipelineSpec->TrySetValue(spec, TestVersionProvider());
    execution->ExtendedPipelineSpec->TrySetValue(extended, TestVersionProvider());
    Tracker_.emplace(*spec, *extended);

    AddCommit("consumer", 1);
    AddCommit("slow", 1);
    for (int second = 1; second <= HistoryLength; ++second) {
        AddCommit("producer", second);
        Observations_[TComputationId("producer")].FutureBounds[TStreamId("stream")].MinEventTimestamp =
            TSystemTimestamp(second % 2 == 0 ? second : 1);
        Process(second);
    }

    bool sawOldParent = false;
    for (int second = 2; second <= HistoryLength; ++second) {
        AddCommit("consumer", second);
        const auto result = Process(HistoryLength + second);
        const auto parentEpoch = GetOrCrash(GetOrCrash(result.Streams, TComputationId("consumer")), TStreamId("result"))->Progress->Epoch;
        const auto childEpoch = GetOrCrash(GetOrCrash(result.Streams, TComputationId("slow")), TStreamId("slow_result"))->Progress->Epoch;
        EXPECT_EQ(childEpoch, parentEpoch) << second;
        sawOldParent |= parentEpoch == -1;
    }
    EXPECT_TRUE(sawOldParent);
}

TEST_F(TWindowHistoryTest, SlowSubscriberReadsCompactedComputationHistory)
{
    for (int second = 1; second <= HistoryLength; ++second) {
        AddCommit("producer", second);
        Process(second);
    }
    EXPECT_EQ(Tracker_->GetRawPointCount(), 2);
    EXPECT_LT(Tracker_->GetAggregatePointCount(), HistoryLength - 100);

    bool usedOlderPoint = false;
    for (int second = 1; second <= HistoryLength; ++second) {
        const auto bound = QueryProducerFromSlowSubscriber(second)->EventWatermark;
        ASSERT_GT(bound, ZeroSystemTimestamp) << second;
        ASSERT_LE(bound, TSystemTimestamp(second)) << second;
        usedOlderPoint |= bound < TSystemTimestamp(second);
        if (second > HistoryLength - 99) {
            EXPECT_EQ(bound, TSystemTimestamp(second));
        }
    }
    EXPECT_TRUE(usedOlderPoint);
}

TEST_F(TWindowHistoryTest, ReplacesOnlyTheCommittingPartitionInHistoricalMinima)
{
    const TComputationId producer("producer");
    const auto& jobs = GetOrCrash(Jobs_, producer);
    ASSERT_EQ(jobs.size(), 2u);

    // Both owners start with the same commit and event bound.
    AddCommit(producer, 10);
    for (const auto& job : jobs) {
        Batch_[job].back().Point->Bounds["stream"].MinEventTimestamp = TSystemTimestamp(3);
    }
    AddCommit(producer, 20);
    Batch_[jobs[0]].back().Point->Bounds["stream"].MinEventTimestamp.reset();
    Batch_[jobs[1]].back().Point->CommitTimestamp = NTransactionClient::TimestampFromUnixTime(25);
    Batch_[jobs[1]].back().Point->Bounds["stream"].MinEventTimestamp = TSystemTimestamp(22);
    AddCommit(producer, 40);
    Process(45);

    // After the first replacement the other owner still contributes the shared minimum.
    EXPECT_EQ(QueryProducerFromSlowSubscriber(10)->EventWatermark, TSystemTimestamp(3));
    EXPECT_EQ(QueryProducerFromSlowSubscriber(20)->EventWatermark, TSystemTimestamp(3));
    // A missing event bound is capped by that owner's physical commit time.
    EXPECT_EQ(QueryProducerFromSlowSubscriber(25)->EventWatermark, TSystemTimestamp(20));
    EXPECT_EQ(QueryProducerFromSlowSubscriber(40)->EventWatermark, TSystemTimestamp(40));
}

TEST_F(TWindowHistoryTest, DenseArchiveMatchesStreamBoundsAcrossMapLayouts)
{
    const TComputationId producer("producer");
    const auto& jobs = GetOrCrash(Jobs_, producer);
    ASSERT_EQ(2u, jobs.size());

    for (ui64 second : {20, 40, 60}) {
        AddCommit(producer, second);
        for (int owner = 0; owner < std::ssize(jobs); ++owner) {
            auto& bounds = Batch_[jobs[owner]].back().Point->Bounds;
            if (owner == 1) {
                bounds.reserve(128);
            }
            GetOrCrash(bounds, TStreamId("stream")).MinEventTimestamp =
                TSystemTimestamp(second - (owner == 1 ? 7 : 3));
        }
    }
    Process(65);
    EXPECT_EQ(TSystemTimestamp(13), QueryProducerFromSlowSubscriber(20)->EventWatermark);
    EXPECT_EQ(TSystemTimestamp(33), QueryProducerFromSlowSubscriber(40)->EventWatermark);
    EXPECT_EQ(TSystemTimestamp(53), QueryProducerFromSlowSubscriber(60)->EventWatermark);
}

TEST_F(TWindowHistoryTest, DenseArchiveRetainsMinimaFromDifferentOwners)
{
    const TComputationId producer("producer");
    const auto& execution = FlowView->State->ExecutionSpec;
    auto spec = CloneYsonStruct(execution->PipelineSpec->GetValue());
    GetOrCrash(spec->Computations, producer)->OutputStreamIds.insert("output0");
    const auto extended = BuildExtendedPipelineSpec(spec);
    execution->PipelineSpec->TrySetValue(spec, TestVersionProvider());
    execution->ExtendedPipelineSpec->TrySetValue(extended, TestVersionProvider());
    Tracker_.emplace(*spec, *extended);

    const auto& jobs = GetOrCrash(Jobs_, producer);
    ASSERT_EQ(2u, jobs.size());
    auto lastBounds = [&] (TJobId jobId, const TStreamId& streamId) -> TStreamInflightBounds& {
        return GetOrCrash(GetOrCrash(Batch_, jobId).back().Point->Bounds, streamId);
    };

    AddCommit(producer, 20);
    lastBounds(jobs.front(), "stream").MinEventTimestamp = TSystemTimestamp(13);
    AddCommit(producer, 40);
    lastBounds(jobs.back(), "stream").MinEventTimestamp = TSystemTimestamp(31);
    lastBounds(jobs.front(), "stream").MinSystemTimestamp = TSystemTimestamp(17);
    lastBounds(jobs.back(), "stream").MinSystemTimestamp = TSystemTimestamp(11);
    lastBounds(jobs.front(), "output0").MinSystemTimestamp = TSystemTimestamp(10);
    lastBounds(jobs.back(), "output0").MinSystemTimestamp = TSystemTimestamp(18);

    const auto current = Process(45);
    const auto& streams = GetOrCrash(current.Streams, producer);
    EXPECT_EQ(TSystemTimestamp(11), GetOrCrash(streams, TStreamId("stream"))->Progress->SystemWatermark);
    EXPECT_EQ(TSystemTimestamp(10), GetOrCrash(streams, TStreamId("output0"))->Progress->SystemWatermark);
    EXPECT_EQ(TSystemTimestamp(13), QueryProducerFromSlowSubscriber(20)->EventWatermark);
    EXPECT_EQ(TSystemTimestamp(31), QueryProducerFromSlowSubscriber(40)->EventWatermark);
}

TEST_F(TWindowHistoryTest, DenseArchiveIncludesTheLastCommitInAPartialGroup)
{
    const TComputationId producer("producer");
    GrowProducer(7);
    const auto& jobs = GetOrCrash(Jobs_, producer);
    AddCommit(producer, 100);
    AddCommit("slow", 100);
    Process(101);

    AddCommit(producer, 200);
    for (int index = 0; index < std::ssize(jobs); ++index) {
        Batch_[jobs[index]].back().Point->CommitTimestamp = NTransactionClient::TimestampFromUnixTime(200 + index);
    }
    Process(207);

    EXPECT_EQ(QueryProducerFromSlowSubscriber(205)->EventWatermark, TSystemTimestamp(100));
    EXPECT_EQ(QueryProducerFromSlowSubscriber(206)->EventWatermark, TSystemTimestamp(200));
}

TEST_F(TWindowHistoryTest, KeepsHistoricalBoundsWhenResumingIndexedUpdates)
{
    const TComputationId producer("producer");
    auto addProducer = [&] (ui64 second, ui64 event) {
        AddCommit(producer, second);
        for (const auto& job : GetOrCrash(Jobs_, producer)) {
            for (auto& [_, bounds] : GetOrCrash(Batch_, job).back().Point->Bounds) {
                bounds.MinEventTimestamp = TSystemTimestamp(event);
            }
        }
    };
    auto observe = [&] (ui64 cut, ui64 now) {
        AddCommit("slow", cut);
        AddCommit("consumer", cut);
        const auto result = Process(now);
        return GetOrCrash(GetOrCrash(result.Streams, TComputationId("slow")), TStreamId("slow_result"))->Progress->EventWatermark;
    };

    addProducer(10, 5);
    addProducer(20, 10);
    EXPECT_EQ(observe(10, 100), TSystemTimestamp(5));

    addProducer(100, 30);
    EXPECT_EQ(observe(105, 160), TSystemTimestamp(30));

    // The late point restores the old bound before the next retained interval.
    addProducer(120, 10);
    addProducer(150, 60);
    EXPECT_EQ(observe(135, 200), TSystemTimestamp(10));
    EXPECT_EQ(observe(136, 201), TSystemTimestamp(10));
    EXPECT_EQ(observe(151, 202), TSystemTimestamp(60));
}

TEST_F(TWindowHistoryTest, KeepsParentCommitLimitsWhenOnlyOtherStreamBoundsChange)
{
    const TComputationId producerId("producer");
    const TComputationId middleId("consumer");
    const TComputationId childId("slow");
    const TStreamId output("result");
    const TStreamId noise("noise");
    const auto& execution = FlowView->State->ExecutionSpec;
    auto spec = CloneYsonStruct(execution->PipelineSpec->GetValue());
    auto& middle = GetOrCrash(spec->Computations, middleId);
    middle->OutputStreamIds.insert(noise);
    middle->StreamsDependency[noise] = {"stream"};
    auto& child = GetOrCrash(spec->Computations, childId);
    child->InputStreamIds = {output};
    child->StreamsDependency["slow_result"] = {output};
    const auto extended = BuildExtendedPipelineSpec(spec);
    execution->PipelineSpec->TrySetValue(spec, TestVersionProvider());
    execution->ExtendedPipelineSpec->TrySetValue(extended, TestVersionProvider());
    Tracker_.emplace(*spec, *extended);

    auto add = [&] (const TComputationId& computationId, TJobId job, ui64 second, TSystemTimestamp event, TSystemTimestamp noiseEvent) {
        auto point = New<TInflightPoint>();
        point->Epoch = execution->GetEpoch();
        point->CommitTimestamp = NTransactionClient::TimestampFromUnixTime(second);
        for (const auto& stream : GetOrCrash(extended->Computations, computationId)->AllStreamIds) {
            auto& bounds = point->Bounds[stream];
            bounds.MinSystemTimestamp = InfinitySystemTimestamp;
            bounds.MinEventTimestamp = stream == noise ? noiseEvent : event;
        }
        auto& report = Observations_[computationId].JobReports[job] = New<TJobStatus>();
        report->set_epoch(point->Epoch);
        SetInflightHistory(report.Get(), std::array{point});
        AppendPendingInflightPoints(&Batch_[job], {point});
    };
    auto addAll = [&] (const TComputationId& computationId, ui64 second, TSystemTimestamp event, TSystemTimestamp noiseEvent) {
        for (const auto& job : GetOrCrash(Jobs_, computationId)) {
            add(computationId, job, second, event, noiseEvent);
        }
    };
    auto check = [&] (const TWindowProgressResult& result, const TComputationId& computationId, const TStreamId& stream, TSystemTimestamp expected) {
        const auto& progress = GetOrCrash(GetOrCrash(result.Streams, computationId), stream)->Progress;
        EXPECT_EQ(progress->Epoch, execution->GetEpoch());
        EXPECT_EQ(progress->EventWatermark, expected);
    };
    auto prepare = [&] (ui64 now) {
        return Tracker_->Process(*FlowView->State, Batch_, Observations_, NTransactionClient::TimestampFromUnixTime(now));
    };
    auto commit = [&] {
        Tracker_->Commit();
        Batch_.clear();
    };
    addAll(producerId, 100, TSystemTimestamp(10), InfinitySystemTimestamp);
    addAll(middleId, 110, InfinitySystemTimestamp, TSystemTimestamp(4));
    addAll(childId, 110, InfinitySystemTimestamp, InfinitySystemTimestamp);
    check(prepare(111), middleId, output, TSystemTimestamp(10));
    commit();
    const auto& middleJobs = GetOrCrash(Jobs_, middleId);
    ASSERT_EQ(middleJobs.size(), 2u);
    constexpr int Rounds = 12;
    for (int round = 0; round < Rounds; ++round) {
        const ui64 second = 200 + 10 * round;
        const TSystemTimestamp event(20 + 10 * round);
        const TSystemTimestamp previous(10 + 10 * round);
        const TSystemTimestamp noiseEvent(round % 2 == 0 ? 3 : 4);
        const TSystemTimestamp previousNoise(round % 2 == 0 ? 4 : 3);
        addAll(producerId, second, event, InfinitySystemTimestamp);
        add(middleId, middleJobs[0], second + 1, InfinitySystemTimestamp, noiseEvent);

        Observations_[middleId].FutureBounds[output].MinEventTimestamp = TSystemTimestamp(1);
        check(prepare(second + 2), middleId, output, TSystemTimestamp(1));
        Observations_[middleId].FutureBounds.clear();
        const auto retried = prepare(second + 2);
        check(retried, middleId, output, previous);
        check(retried, middleId, noise, std::min(noiseEvent, previousNoise));
        commit();

        add(middleId, middleJobs[1], second + 3, InfinitySystemTimestamp, noiseEvent);
        const auto advanced = prepare(second + 4);
        check(advanced, middleId, output, event);
        check(advanced, middleId, noise, noiseEvent);
        commit();
    }

    prepare(1000);
    commit();
    EXPECT_GT(Tracker_->GetAggregatePointCount(), 0);

    for (int round = 0; round < Rounds; ++round) {
        for (int offset : {1, 3}) {
            const ui64 cut = 200 + 10 * round + offset;
            const TSystemTimestamp expected(offset == 1 ? 10 + 10 * round : 20 + 10 * round);
            addAll(childId, cut, InfinitySystemTimestamp, InfinitySystemTimestamp);
            for (int attempt = 0; attempt < 2; ++attempt) {
                check(prepare(1000 + cut), childId, TStreamId("slow_result"), expected);
            }
            commit();
        }
    }
}

TEST_F(TWindowHistoryTest, CompactionDoesNotExtendAnOldWitnessAcrossAFutureChange)
{
    const auto eventBound = [] (ui64 second) {
        return TSystemTimestamp(second % 2 == 0 ? second : 1);
    };
    for (int second = 1; second <= HistoryLength; ++second) {
        AddCommit("producer", second);
        Observations_[TComputationId("producer")].FutureBounds[TStreamId("stream")].MinEventTimestamp = eventBound(second);
        Process(second);
    }

    int missing = 0;
    for (int second = 1; second <= HistoryLength; ++second) {
        const auto progress = QueryProducerFromSlowSubscriber(second);
        if (progress->Epoch == -1) {
            EXPECT_EQ(progress->EventWatermark, ZeroSystemTimestamp) << second;
            EXPECT_EQ(progress->State, EStreamState::Active);
            ++missing;
        } else {
            EXPECT_EQ(progress->EventWatermark, eventBound(second)) << second;
        }
    }
    EXPECT_GT(missing, 0);
    EXPECT_LT(missing, HistoryLength - 99);
}

TEST_F(TInputSystemWatermarkTest, UnavailableSourceAdvancesItsOutputWithoutAnotherCommit)
{
    auto spec = New<TPipelineSpec>();
    auto source = New<TComputationSpec>();
    source->SourceStreams["queue"] = New<TSourceSpec>();
    source->InputStreamIds.insert("side");
    source->OutputStreamIds = {"plain", "limited"};
    source->StreamsDependency["plain"] = {"queue"};
    source->StreamsDependency["limited"] = {"queue", "side"};
    auto generator = source->WatermarkStrategy->WatermarkGenerator = New<TWatermarkGeneratorSpec>();
    generator->OutOfOrdernessBound = TDuration::Seconds(5);
    generator->IdlePartitions = New<TIdlePartitionsSpec>();
    generator->IdlePartitions->MaxRatio = 1;
    generator->UnavailablePartitionGroups->MinAvailableGroups = 0;
    spec->Computations["source"] = source;
    auto side = New<TComputationSpec>();
    side->OutputStreamIds.insert("side");
    spec->Computations["external"] = side;
    auto subscriber = New<TComputationSpec>();
    subscriber->InputStreamIds.insert("plain");
    spec->Computations["subscriber"] = subscriber;
    auto extended = BuildExtendedPipelineSpec(spec);

    const auto& state = FlowView->State;
    const auto& execution = state->ExecutionSpec;
    execution->PipelineSpec->TrySetValue(spec, TestVersionProvider());
    execution->ExtendedPipelineSpec->TrySetValue(extended, TestVersionProvider());
    state->StartMutation();
    THashMap<TComputationId, TJobId> jobs;
    THashMap<TComputationId, TComputationProgressObservation> observations;
    auto addJob = [&] (const TComputationId& computationId, ui32 key) {
        auto partition = New<TPartition>();
        partition->PartitionId = TPartitionId(TGuid::Create());
        partition->ComputationId = computationId;
        partition->State = EPartitionState::Executing;
        partition->StateTimestamp = TInstant::Now();
        auto& observation = observations[computationId];
        if (computationId == TComputationId("source")) {
            partition->SourceKey = MakeKey(key);
            observation.Groups.emplace(*partition->SourceKey, TAvailabilityGroupOrigin{"queue", std::to_string(key)});
        }
        execution->Layout->CreatePartition(partition);
        auto job = New<TJob>();
        job->JobId = TJobId(TGuid::Create());
        job->PartitionId = partition->PartitionId;
        execution->Layout->CreateJob(job);
        return job->JobId;
    };
    for (const auto& [computationId, _] : spec->Computations) {
        jobs.emplace(computationId, addJob(computationId, 0));
    }
    const TComputationId sourceId("source");
    const auto healthyJob = addJob(sourceId, 1);
    state->CommitMutation();
    state->StartMutation();
    TWindowProgressTracker tracker(*spec, *extended);
    auto timestamp = [] (ui64 time) {
        return NTransactionClient::TimestampFromUnixTime(time);
    };
    tracker.Process(*state, {}, observations, timestamp(50));
    tracker.Commit();

    TJobInflightPoints batch;
    for (const auto& [computationId, job] : jobs) {
        auto point = New<TInflightPoint>();
        point->Epoch = execution->GetEpoch();
        point->CommitTimestamp = timestamp(computationId == TComputationId("external") ? 90 : 100);
        auto report = New<TJobStatus>();
        report->set_epoch(point->Epoch);
        for (const auto& local : GetOrCrash(extended->Computations, computationId)->AllStreamIds) {
            point->Bounds[local].MinEventTimestamp = local == TStreamId("side") ? TSystemTimestamp(65) : TSystemTimestamp(20);
            GetOrCreateJobStream(report->mutable_stream_reports(), local.Underlying()).mutable_inflight_metrics();
        }
        SetInflightHistory(report.Get(), std::array{point});
        batch[job].push_back({std::move(point)});
        GetOrCrash(observations, computationId).JobReports.emplace(job, std::move(report));
    }
    auto& healthyReport = observations[sourceId].JobReports[healthyJob] = New<TJobStatus>();
    healthyReport->set_epoch(execution->GetEpoch());
    ui64 nextHealthyCommit = 100;
    auto process = [&] (ui64 now) {
        for (; nextHealthyCommit <= now; ++nextHealthyCommit) {
            auto point = New<TInflightPoint>();
            point->CommitTimestamp = timestamp(nextHealthyCommit);
            point->Epoch = healthyReport->epoch();
            for (const auto& stream : GetOrCrash(extended->Computations, sourceId)->AllStreamIds) {
                auto& bounds = point->Bounds[stream];
                if (nextHealthyCommit >= 161 && nextHealthyCommit < 165) {
                    bounds.MinEventTimestamp = TSystemTimestamp(110);
                }
            }
            SetInflightHistory(healthyReport.Get(), std::array{point});
            batch[healthyJob].push_back({std::move(point)});
        }
        auto result = tracker.Process(*state, batch, observations, timestamp(now));
        tracker.Commit();
        batch.clear();
        return result.Streams;
    };
    EXPECT_EQ(GetOrCrash(GetOrCrash(process(110), TComputationId("source")), TStreamId("plain"))->Progress->EventWatermark, TSystemTimestamp(20));

    auto& observed = GetOrCrash(observations, TComputationId("source"));
    const auto& report = GetOrCrash(observed.JobReports, GetOrCrash(jobs, TComputationId("source")));
    const auto previous = observed;
    observed.UnavailableGroups["queue"]["0"] = TSystemTimestamp(120);
    EXPECT_FALSE(HasSameProgressCoverage(previous, observed));
    const auto discovered = GetOrCrash(process(130), sourceId);
    EXPECT_EQ(GetOrCrash(discovered, TStreamId("plain"))->Progress->EventWatermark, TSystemTimestamp(115));
    GetOrCreateJobStream(report->mutable_stream_reports(), "queue").mutable_inflight_metrics()->set_unavailable_timestamp(150);
    const auto updated = GetOrCrash(process(160), TComputationId("source"));
    const auto& queue = GetOrCrash(updated, TStreamId("queue"));
    EXPECT_EQ(queue->Progress->EventWatermark, TSystemTimestamp(145));
    EXPECT_EQ(queue->Bounds.MinEventTimestamp, TSystemTimestamp(145));
    EXPECT_EQ(queue->Bounds.MinSystemTimestamp, TSystemTimestamp(100));
    EXPECT_EQ(GetOrCrash(DecodeInflightPoint(*report, report->inflight_history(0))->Bounds, TStreamId("queue")).MinEventTimestamp, TSystemTimestamp(20));
    EXPECT_EQ(GetOrCrash(updated, TStreamId("plain"))->Progress->EventWatermark, TSystemTimestamp(145));
    EXPECT_EQ(GetOrCrash(updated, TStreamId("plain"))->Progress->SystemWatermark, TSystemTimestamp(100));
    EXPECT_EQ(GetOrCrash(updated, TStreamId("limited"))->Progress->EventWatermark, TSystemTimestamp(65));

    // Future source keys constrain the same local certificate.
    observed.FutureBounds[TStreamId("queue")].MinEventTimestamp = TSystemTimestamp(130);
    const auto constrained = GetOrCrash(process(170), TComputationId("source"));
    EXPECT_EQ(GetOrCrash(constrained, TStreamId("queue"))->Bounds.MinEventTimestamp, TSystemTimestamp(130));
    EXPECT_EQ(GetOrCrash(constrained, TStreamId("plain"))->Progress->EventWatermark, TSystemTimestamp(130));

    GetOrCreateJobStream(report->mutable_stream_reports(), "queue").mutable_inflight_metrics()->clear_unavailable_timestamp();
    observed.UnavailableGroups.clear();
    process(180);
    process(220);

    // After compaction the subscriber sees the source rule and future bounds as of its own commit.
    const TComputationId subscriberId("subscriber");
    const auto& subscriberJob = GetOrCrash(jobs, subscriberId);
    const auto& subscriberReport = GetOrCrash(GetOrCrash(observations, subscriberId).JobReports, subscriberJob);
    auto historicalEvent = [&] (ui64 cut, ui64 clockOffset = 220) {
        auto point = New<TInflightPoint>();
        point->Epoch = execution->GetEpoch();
        point->CommitTimestamp = timestamp(cut);
        for (const auto& local : GetOrCrash(extended->Computations, subscriberId)->AllStreamIds) {
            point->Bounds[local] = {};
        }
        SetInflightHistory(subscriberReport.Get(), std::array{point});
        batch[subscriberJob].push_back({std::move(point)});
        const auto streams = process(clockOffset + cut);
        return GetOrCrash(GetOrCrash(streams, subscriberId), TStreamId("plain"))->Progress->EventWatermark;
    };
    EXPECT_EQ(historicalEvent(129), TSystemTimestamp(20));
    EXPECT_EQ(historicalEvent(159), TSystemTimestamp(115));
    EXPECT_EQ(historicalEvent(160), TSystemTimestamp(145));
    // The healthy owner can take over or relinquish the historical minimum between health reports.
    EXPECT_EQ(historicalEvent(161), TSystemTimestamp(110));
    EXPECT_EQ(historicalEvent(165), TSystemTimestamp(145));
    EXPECT_EQ(historicalEvent(170), TSystemTimestamp(130));
    EXPECT_EQ(historicalEvent(180), TSystemTimestamp(20));

    // Idle runs alternate with resumed reads across two compaction levels.
    observed.FutureBounds.clear();
    process(490);
    const auto& sourceJob = GetOrCrash(jobs, TComputationId("source"));
    const auto initialPoint = DecodeInflightPoint(*report, report->inflight_history(0));
    for (int second = 500; second <= 900; ++second) {
        auto point = CloneYsonStruct(initialPoint);
        point->CommitTimestamp = timestamp(second);
        if (second % 6 <= 3) {
            point->IdleTimestamp = TSystemTimestamp(second);
        }
        batch[sourceJob].push_back({std::move(point)});
        if (second == 700 || second == 900) {
            SetInflightHistory(report.Get(), std::array{batch[sourceJob].back().Point});
            process(second + 1);
        }
    }

    bool usedEarlierIdlePoint = false;
    for (int second = 500; second < 900; ++second) {
        const auto event = historicalEvent(second, /*clockOffset*/ 905);
        if (event > TSystemTimestamp(20)) {
            const i64 witness = event.Underlying() + 5;
            EXPECT_LE(second % 6, 3) << second;
            EXPECT_GE(witness, second - second % 6);
            EXPECT_LE(witness, second);
            usedEarlierIdlePoint |= witness < second;
        }
    }
    EXPECT_TRUE(usedEarlierIdlePoint);
    EXPECT_EQ(historicalEvent(900, /*clockOffset*/ 905), TSystemTimestamp(895));
}

TEST_F(TInputSystemWatermarkTest, ArchivedLateDataWatermarkTracksChangingPartitionRanks)
{
    const TComputationId sourceId("source");
    const TComputationId childId("subscriber");
    const TStreamId queue("queue");
    const TStreamId output("output");
    auto spec = New<TPipelineSpec>();
    auto& source = spec->Computations[sourceId] = New<TComputationSpec>();
    source->SourceStreams[queue] = New<TSourceSpec>();
    source->OutputStreamIds.insert(output);
    source->StreamsDependency[output] = {queue};
    auto generator = source->WatermarkStrategy->WatermarkGenerator = New<TWatermarkGeneratorSpec>();
    generator->OutOfOrdernessBound = TDuration::Seconds(2);
    generator->IdlePartitions = New<TIdlePartitionsSpec>();
    generator->IdlePartitions->MaxRatio = 0.25;
    generator->LateDataPartitions = New<TLateDataPartitionsSpec>();
    generator->LateDataPartitions->Value = TWatermarkPercentile(50);
    generator->LateDataPartitions->Delay = TDuration::Seconds(3);
    auto& child = spec->Computations[childId] = New<TComputationSpec>();
    child->InputStreamIds.insert(output);

    const auto extended = BuildExtendedPipelineSpec(spec);
    const auto& state = FlowView->State;
    const auto& execution = state->ExecutionSpec;
    execution->PipelineSpec->TrySetValue(spec, TestVersionProvider());
    execution->ExtendedPipelineSpec->TrySetValue(extended, TestVersionProvider());
    THashMap<TComputationId, TComputationProgressObservation> observations;
    auto addJob = [&] (const TComputationId& computationId, std::optional<ui32> sourceKey) {
        auto partition = New<TPartition>();
        partition->PartitionId = TPartitionId(TGuid::Create());
        partition->ComputationId = computationId;
        partition->State = EPartitionState::Executing;
        partition->StateTimestamp = TInstant::Now();
        if (sourceKey) {
            partition->SourceKey = MakeKey(*sourceKey);
            observations[computationId].Groups.emplace(*partition->SourceKey, TAvailabilityGroupOrigin{queue, *sourceKey % 2 == 0 ? "even" : "odd"});
        }
        execution->Layout->CreatePartition(partition);
        auto job = New<TJob>();
        job->JobId = TJobId(TGuid::Create());
        job->PartitionId = partition->PartitionId;
        execution->Layout->CreateJob(job);
        observations[computationId].JobReports[job->JobId] = New<TJobStatus>();
        return job->JobId;
    };

    state->StartMutation();
    std::vector<TJobId> jobs;
    for (ui32 key = 0; key < 4; ++key) {
        jobs.push_back(addJob(sourceId, key));
    }
    const auto childJob = addJob(childId, std::nullopt);
    state->CommitMutation();
    state->StartMutation();

    TWindowProgressTracker tracker(*spec, *extended);
    TJobInflightPoints batch;
    auto addPoint = [&] (
        const TComputationId& computationId,
        TJobId job,
        ui64 second,
        TSystemTimestamp event,
        std::optional<TSystemTimestamp> idleTimestamp = std::nullopt) {
        auto point = New<TInflightPoint>();
        point->Epoch = execution->GetEpoch();
        point->IdleTimestamp = idleTimestamp;
        point->CommitTimestamp = NTransactionClient::TimestampFromUnixTime(second);
        for (const auto& stream : GetOrCrash(extended->Computations, computationId)->AllStreamIds) {
            point->Bounds[stream].MinEventTimestamp = event;
        }
        const auto& report = GetOrCrash(observations[computationId].JobReports, job);
        auto heartbeat = ExtractInflightHistory(report.Get());
        heartbeat.push_back(point);
        AppendPendingInflightPoints(&batch[job], heartbeat);
        report->set_epoch(point->Epoch);
        SetInflightHistory(report.Get(), std::array{point});
    };
    auto process = [&] (ui64 second) {
        auto result = tracker.Process(*state, batch, observations, NTransactionClient::TimestampFromUnixTime(second));
        tracker.Commit();
        batch.clear();
        return result;
    };
    process(50);
    const ui64 initialEvents[] = {10, 20, 20, 90};
    for (int index = 0; index < 4; ++index) {
        addPoint(sourceId, jobs[index], 100, TSystemTimestamp(initialEvents[index]));
    }
    addPoint(childId, childJob, 100, InfinitySystemTimestamp);
    process(100);

    addPoint(sourceId, jobs[0], 105, TSystemTimestamp(10), TSystemTimestamp(100));
    addPoint(sourceId, jobs[0], 108, TSystemTimestamp(10));
    addPoint(sourceId, jobs[0], 111, TSystemTimestamp(60));
    addPoint(sourceId, jobs[3], 112, TSystemTimestamp(20));
    addPoint(sourceId, jobs[2], 113, TSystemTimestamp(70));
    observations[sourceId].FutureBounds[queue].MinEventTimestamp = TSystemTimestamp(33);
    process(115);
    observations[sourceId].FutureBounds.clear();
    process(200);
    ASSERT_GT(tracker.GetAggregatePointCount(), 0);

    auto query = [&] (ui64 cut) {
        addPoint(childId, childJob, cut, InfinitySystemTimestamp);
        const auto result = process(200 + cut);
        return GetOrCrash(GetOrCrash(result.Streams, childId), output)->Progress;
    };
    // While the first partition is idle, the percentile rises from 20 to 90.
    for (const auto [cut, expected] : {std::pair{104, 15}, {105, 85}, {108, 15}, {110, 15}, {111, 55}, {112, 20}, {113, 55}, {115, 33}}) {
        const auto progress = query(cut);
        EXPECT_EQ(progress->Epoch, execution->GetEpoch()) << cut;
        EXPECT_EQ(progress->EventWatermark, TSystemTimestamp(expected)) << cut;
    }

    // The unavailable group raises the percentile. The healthy owners still have witnesses at 115.
    const auto setUnavailable = [&] (std::optional<TSystemTimestamp> timestamp) {
        for (int index : {1, 3}) {
            const auto& report = GetOrCrash(observations[sourceId].JobReports, jobs[index]);
            auto* metrics = GetOrCreateJobStream(report->mutable_stream_reports(), queue.Underlying()).mutable_inflight_metrics();
            if (timestamp) {
                metrics->set_unavailable_timestamp(timestamp->Underlying());
            } else {
                metrics->clear_unavailable_timestamp();
            }
        }
    };
    setUnavailable(TSystemTimestamp(240));
    process(340);
    setUnavailable(std::nullopt);
    process(380);
    process(450);
    EXPECT_EQ(query(339)->EventWatermark, TSystemTimestamp(55));
    EXPECT_EQ(query(340)->EventWatermark, TSystemTimestamp(115));
    EXPECT_EQ(query(380)->EventWatermark, TSystemTimestamp(55));

    addPoint(sourceId, jobs[0], 640, TSystemTimestamp(5));
    process(645);
    process(700);
    // The subscriber uses the last available sample until the next partition commit.
    EXPECT_EQ(query(620)->EventWatermark, TSystemTimestamp(55));
    EXPECT_EQ(query(640)->EventWatermark, TSystemTimestamp(15));

    // Disabled group reports must not refresh the witness for a late partition.
    auto lateOnly = CloneYsonStruct(spec);
    GetOrCrash(lateOnly->Computations, sourceId)->WatermarkStrategy->WatermarkGenerator->UnavailablePartitionGroups.Reset();
    TWindowProgressTracker lateTracker(*lateOnly, *extended);
    addPoint(sourceId, jobs[0], /*second*/ 1000, TSystemTimestamp(20));
    lateTracker.Process(*state, batch, observations, NTransactionClient::TimestampFromUnixTime(1000));
    lateTracker.Commit();
    batch.clear();

    for (int index = 1; index < 4; ++index) {
        addPoint(sourceId, jobs[index], /*second*/ 1200, TSystemTimestamp(1200));
    }

    observations[sourceId].UnavailableGroups[queue]["even"] = TSystemTimestamp(1200);
    const auto result = lateTracker.Process(*state, batch, observations, NTransactionClient::TimestampFromUnixTime(1200));
    EXPECT_EQ(GetOrCrash(GetOrCrash(result.Streams, sourceId), output)->Progress->EventWatermark, TSystemTimestamp(1000));
}

TEST_F(TInputSystemWatermarkTest, SourceCoverageAfterOwnerChangeAndKeyDiscovery)
{
    const TComputationId source("source");
    const TStreamId queue("queue");
    const TStreamId output("output");
    auto spec = New<TPipelineSpec>();
    auto& computation = spec->Computations[source] = New<TComputationSpec>();
    computation->SourceStreams[queue] = New<TSourceSpec>();
    computation->OutputStreamIds.insert(output);
    computation->StreamsDependency[output] = {queue};
    const auto extended = BuildExtendedPipelineSpec(spec);
    const auto& state = FlowView->State;
    const auto& execution = state->ExecutionSpec;
    execution->PipelineSpec->TrySetValue(spec, TestVersionProvider());
    execution->ExtendedPipelineSpec->TrySetValue(extended, TestVersionProvider());
    TWindowProgressTracker tracker(*spec, *extended);
    THashMap<TComputationId, TComputationProgressObservation> observations;
    auto& observed = observations[source];
    TJobInflightPoints batch;

    auto addKey = [&] (ui32 key) {
        auto partition = New<TPartition>();
        partition->PartitionId = TPartitionId(TGuid::Create());
        partition->ComputationId = source;
        partition->State = EPartitionState::Executing;
        partition->StateTimestamp = TInstant::Now();
        partition->SourceKey = MakeKey(key);
        observed.Groups.emplace(*partition->SourceKey, TAvailabilityGroupOrigin{queue, "group"});
        execution->Layout->CreatePartition(partition);
        return partition->PartitionId;
    };
    auto startJob = [&] (TPartitionId partition) {
        auto job = New<TJob>();
        job->JobId = TJobId(TGuid::Create());
        job->PartitionId = partition;
        execution->Layout->CreateJob(job);
        return job->JobId;
    };
    auto addPoint = [&] (TJobId job, ui64 second) {
        auto& report = observed.JobReports[job];
        auto point = New<TInflightPoint>();
        point->Epoch = execution->GetEpoch();
        point->CommitTimestamp = NTransactionClient::TimestampFromUnixTime(second);
        point->Bounds.emplace(queue, TStreamInflightBounds{});
        point->Bounds.emplace(output, TStreamInflightBounds{});
        report = New<TJobStatus>();
        report->set_epoch(point->Epoch);
        SetInflightHistory(report.Get(), std::array{point});
        batch[job].push_back({std::move(point)});
    };
    auto process = [&] (ui64 second) {
        auto result = tracker.Process(*state, batch, observations, NTransactionClient::TimestampFromUnixTime(second));
        tracker.Commit();
        batch.clear();
        return GetOrCrash(result.Streams, source);
    };

    state->StartMutation();
    const auto firstKey = addKey(0);
    const auto oldJob = startJob(firstKey);
    state->CommitMutation();
    state->StartMutation();
    process(10);
    addPoint(oldJob, 20);
    addPoint(oldJob, 30);
    EXPECT_EQ(GetOrCrash(process(35), output)->Progress->EventWatermark, TSystemTimestamp(30));

    addPoint(oldJob, 39);
    execution->Layout->RemoveJob(oldJob, EJobFinishReason::Rebalanced);
    const auto replacement = startJob(firstKey);
    state->CommitMutation();
    state->StartMutation();
    EXPECT_EQ(GetOrCrash(process(50), queue)->Progress->Epoch, -1);
    addPoint(replacement, 55);
    EXPECT_EQ(GetOrCrash(process(60), output)->Progress->Epoch, execution->GetEpoch());

    const auto secondJob = startJob(addKey(1));
    state->CommitMutation();
    state->StartMutation();
    process(80);
    addPoint(replacement, 85);
    EXPECT_EQ(GetOrCrash(process(90), queue)->Progress->Epoch, -1);

    // Queue and output use the same complete set of owners, including the newly discovered key.
    addPoint(secondJob, 75);
    const auto streams = process(95);
    EXPECT_EQ(GetOrCrash(streams, queue)->Progress->Epoch, execution->GetEpoch());
    EXPECT_EQ(GetOrCrash(streams, output)->Progress->Epoch, execution->GetEpoch());
    addPoint(secondJob, 96);
    const auto recovered = GetOrCrash(process(100), output)->Progress;
    EXPECT_EQ(recovered->Epoch, execution->GetEpoch());
    EXPECT_EQ(recovered->EventWatermark, TSystemTimestamp(85));
    EXPECT_EQ(recovered->SystemWatermark, TSystemTimestamp(85));

    auto& future = observed.FutureBounds[queue];
    future.MinEventTimestamp = TSystemTimestamp(50);
    auto changed = process(101);
    EXPECT_EQ(GetOrCrash(changed, queue)->Progress->EventWatermark, TSystemTimestamp(50));
    EXPECT_EQ(GetOrCrash(changed, output)->Progress->Epoch, execution->GetEpoch());
    EXPECT_EQ(GetOrCrash(changed, output)->Progress->EventWatermark, TSystemTimestamp(50));

    // The source and its output see the same version of the remaining future work.
    addPoint(replacement, 104);
    addPoint(secondJob, 105);
    future.MinEventTimestamp = TSystemTimestamp(65);
    changed = process(110);
    EXPECT_EQ(GetOrCrash(changed, queue)->Progress->EventWatermark, TSystemTimestamp(65));
    EXPECT_EQ(GetOrCrash(changed, output)->Progress->EventWatermark, TSystemTimestamp(65));

    // Even an entirely empty source must acknowledge suspension in this epoch.
    observed.FutureBounds.clear();
    for (auto job : {replacement, secondJob}) {
        addPoint(job, 115);
        const auto& point = batch[job].back().Point;
        point->Bounds[queue].Empty = true;
        point->Bounds[output].Empty = true;
        SetInflightHistory(GetOrCrash(observed.JobReports, job).Get(), std::array{point});
    }
    EXPECT_EQ(GetOrCrash(process(120), output)->Progress->State, EStreamState::Active);
}

TEST_F(TInputSystemWatermarkTest, AdvancesWithMixedOlderEpochs)
{
    PreparePipeline();
    const auto currentEpoch = FlowView->State->ExecutionSpec->GetEpoch();
    ASSERT_GT(currentEpoch, 4);

    ASSERT_NO_FATAL_FAILURE(SetPartitionTraverseData("producer", {currentEpoch - 1, currentEpoch - 2}, {TSystemTimestamp(450), TSystemTimestamp(250)}));
    ASSERT_NO_FATAL_FAILURE(SetPartitionTraverseData("consumer", {currentEpoch - 3, currentEpoch - 4}, {TSystemTimestamp(400), TSystemTimestamp(300)}));
    FlowView->State->TraverseData->InputSystemWatermark = TSystemTimestamp(100);

    JobManager->AggregateTraverseData(FlowView);

    EXPECT_TRUE(FlowView->EphemeralState->TraverseUncoveredComputations.empty());
    EXPECT_EQ(GetComputationStreamWatermark("producer", "stream"), TSystemTimestamp(250));
    EXPECT_EQ(GetComputationStreamWatermark("consumer", "stream"), TSystemTimestamp(300));
    EXPECT_EQ(FlowView->State->TraverseData->UnitedOutputStream->SystemWatermark, TSystemTimestamp(250));
    EXPECT_EQ(FlowView->State->TraverseData->InputSystemWatermark, TSystemTimestamp(250));
}

TEST_F(TInputSystemWatermarkTest, DoesNotRetreatWithMixedOlderEpochs)
{
    PreparePipeline();
    const auto currentEpoch = FlowView->State->ExecutionSpec->GetEpoch();
    ASSERT_GT(currentEpoch, 4);

    ASSERT_NO_FATAL_FAILURE(SetPartitionTraverseData("producer", {currentEpoch - 1, currentEpoch - 2}, {TSystemTimestamp(450), TSystemTimestamp(250)}));
    ASSERT_NO_FATAL_FAILURE(SetPartitionTraverseData("consumer", {currentEpoch - 3, currentEpoch - 4}, {TSystemTimestamp(400), TSystemTimestamp(300)}));
    FlowView->State->TraverseData->InputSystemWatermark = TSystemTimestamp(275);

    JobManager->AggregateTraverseData(FlowView);

    EXPECT_EQ(FlowView->State->TraverseData->InputSystemWatermark, TSystemTimestamp(275));
}

TEST_F(TInputSystemWatermarkTest, DoesNotAdvanceWithoutFullPartitionCoverage)
{
    PreparePipeline();
    const auto currentEpoch = FlowView->State->ExecutionSpec->GetEpoch();

    ASSERT_NO_FATAL_FAILURE(SetPartitionTraverseData("producer", {currentEpoch - 1, currentEpoch - 2}, {TSystemTimestamp(450), TSystemTimestamp(250)}));
    ASSERT_NO_FATAL_FAILURE(SetPartitionTraverseData("consumer", {currentEpoch - 3, currentEpoch - 4}, {TSystemTimestamp(400), TSystemTimestamp(300)}));
    FlowView->State->TraverseData->InputSystemWatermark = TSystemTimestamp(100);

    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        if (partition->ComputationId == TComputationId("consumer")) {
            FlowView->State->ExecutionSpec->Layout->UpdatePartition(
                partitionId,
                EPartitionState::Interrupted,
                currentEpoch,
                TInstant::Now());
            break;
        }
    }

    JobManager->AggregateTraverseData(FlowView);

    EXPECT_EQ(FlowView->EphemeralState->TraverseUncoveredComputations, THashSet<TComputationId>{"consumer"});
    EXPECT_EQ(FlowView->State->TraverseData->InputSystemWatermark, TSystemTimestamp(100));
}

TEST_F(TInputSystemWatermarkTest, DoesNotAdvanceWithoutPartitionTraverseData)
{
    PreparePipeline();
    const auto currentEpoch = FlowView->State->ExecutionSpec->GetEpoch();

    ASSERT_NO_FATAL_FAILURE(SetPartitionTraverseData("producer", {currentEpoch - 1, currentEpoch - 2}, {TSystemTimestamp(450), TSystemTimestamp(250)}));
    ASSERT_NO_FATAL_FAILURE(SetPartitionTraverseData("consumer", {currentEpoch - 3, currentEpoch - 4}, {TSystemTimestamp(400), TSystemTimestamp(300)}));
    FlowView->State->TraverseData->InputSystemWatermark = TSystemTimestamp(100);

    TPartitionId missingPartitionId;
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        if (partition->ComputationId == TComputationId("consumer")) {
            ASSERT_EQ(partition->State, EPartitionState::Executing);
            missingPartitionId = partitionId;
            break;
        }
    }

    ASSERT_TRUE(missingPartitionId);
    auto& snapshot = GetOrCrash(FlowView->Feedback->PartitionJobStatuses, missingPartitionId)->LastTraverseData;
    auto savedSnapshot = std::exchange(snapshot, {});

    JobManager->AggregateTraverseData(FlowView);

    EXPECT_EQ(FlowView->EphemeralState->PartitionMissingTraverseData, missingPartitionId);
    EXPECT_TRUE(FlowView->EphemeralState->TraverseUncoveredComputations.empty());
    EXPECT_EQ(FlowView->State->TraverseData->InputSystemWatermark, TSystemTimestamp(100));

    snapshot = std::move(savedSnapshot);
    JobManager->AggregateTraverseData(FlowView);

    EXPECT_FALSE(FlowView->EphemeralState->PartitionMissingTraverseData);
    EXPECT_EQ(FlowView->State->TraverseData->InputSystemWatermark, TSystemTimestamp(250));
}

////////////////////////////////////////////////////////////////////////////////

class TTimerReadyWatermarkTest
    : public TJobManagerTest
{
public:
    struct TPartitionStream
    {
        std::optional<ui64> SystemWatermark;
        std::optional<ui64> MinTriggerTimestamp;
        std::optional<i64> ReadyCount;
    };

    using TPartitionStreams = THashMap<TStreamId, TPartitionStream>;

    const TComputationId ProducerId = TComputationId("producer");
    const TComputationId ConsumerId = TComputationId("timers");
    const TStreamId InputStreamId = TStreamId("stream");
    const TStreamId TimerStreamId = TStreamId("timer");
    const TStreamId EventTimerStreamId = TStreamId("event_timer");
    const TStreamId SystemTimerStreamId = TStreamId("system_timer");

    //! A producer feeds the input stream of a computation with timers of every time type.
    void PreparePipeline()
    {
        auto spec = New<TPipelineSpec>();
        auto producerSpec = CreateGenericComputationSpec<TSimpleComputation>();
        producerSpec->InputStreamIds.clear();
        producerSpec->KeyVisitorStreams["source"] = New<TKeyVisitorStreamSpec>();
        producerSpec->OutputStreamIds.insert(InputStreamId);
        spec->Computations[ProducerId] = std::move(producerSpec);

        auto consumerSpec = CreateGenericComputationSpec<TSimpleComputation>();
        consumerSpec->InputStreamIds = {InputStreamId};
        auto addTimer = [&] (const TStreamId& timerStreamId, ETimeType timeType, THashMap<TStreamId, TDuration> streamsWithDelays) {
            auto timerSpec = New<TTimerSpec>();
            timerSpec->TimeType = timeType;
            timerSpec->StreamsWithDelays = std::move(streamsWithDelays);
            consumerSpec->TimerStreams[timerStreamId] = std::move(timerSpec);
        };

        addTimer(TimerStreamId, ETimeType::CurrentTime, {{InputStreamId, TDuration::Seconds(10)}});
        addTimer(EventTimerStreamId, ETimeType::EventTime, {{InputStreamId, TDuration::Zero()}});
        addTimer(SystemTimerStreamId, ETimeType::SystemTime, {{InputStreamId, TDuration::Seconds(5)}});
        spec->Computations[ConsumerId] = std::move(consumerSpec);

        auto dynamicSpec = New<TDynamicPipelineSpec>();
        dynamicSpec->JobManager->AsyncBalancing = false;

        for (const auto& [computationId, partitionCount] : {std::pair(ProducerId, 1u), std::pair(ConsumerId, 2u)}) {
            dynamicSpec->Computations[computationId] = New<TDynamicComputationSpec>();
            dynamicSpec->Computations[computationId]->Parameters->AddChild(
                "desired_partition_count",
                NYTree::ConvertToNode(partitionCount));
        }

        Prepare(spec, dynamicSpec);
        FlowView->State->CurrentTimestamp = TSystemTimestamp(1000);
        FlowView->State->StartMutation();
        JobManager->DoPartitioning(FlowView);
        SetProducerWatermarks(/*systemWatermark*/ 1000, /*eventWatermark*/ 1000);
    }

    std::vector<TPartitionId> GetPartitionIds(const TComputationId& computationId)
    {
        std::vector<TPartitionId> partitionIds;
        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            if (partition->ComputationId == computationId) {
                partitionIds.push_back(partitionId);
            }
        }

        Sort(partitionIds);
        return partitionIds;
    }

    void SetNodeTraverseData(const TPartitionId& partitionId, const TComputationId& computationId, const std::function<void(const TStreamId&, const TStreamTraverseDataPtr&)>& fillStream)
    {
        const auto& extendedSpec = GetOrCrash(
            FlowView->State->ExecutionSpec->ExtendedPipelineSpec->GetValue()->Computations,
            computationId);
        auto node = New<TNodeTraverseData>();
        for (const auto& streamId : extendedSpec->AllStreamIds) {
            auto stream = New<TStreamTraverseData>();
            stream->Epoch = FlowView->State->ExecutionSpec->GetEpoch();
            stream->SystemWatermark = stream->EventWatermark = FlowView->State->CurrentTimestamp;
            fillStream(streamId, stream);
            node->Streams[streamId] = std::move(stream);
        }

        auto status = New<TPartitionJobStatus>();
        status->LastTraverseData = TTraverseSnapshot::FromNode(*node);
        FlowView->Feedback->PartitionJobStatuses[partitionId] = std::move(status);
    }

    void SetProducerWatermarks(ui64 systemWatermark, ui64 eventWatermark)
    {
        for (const auto& partitionId : GetPartitionIds(ProducerId)) {
            SetNodeTraverseData(partitionId, ProducerId, [&] (const TStreamId& /*streamId*/, const TStreamTraverseDataPtr& stream) {
                stream->SystemWatermark = TSystemTimestamp(systemWatermark);
                stream->EventWatermark = TSystemTimestamp(eventWatermark);
            });
        }
    }

    //! Unspecified streams report the current timestamp as their watermark and no timers.
    void SetPartitionTraverseData(const std::vector<TPartitionStreams>& partitionStreams)
    {
        auto partitionIds = GetPartitionIds(ConsumerId);
        ASSERT_EQ(std::ssize(partitionIds), std::ssize(partitionStreams));

        for (int index = 0; index < std::ssize(partitionIds); ++index) {
            SetNodeTraverseData(partitionIds[index], ConsumerId, [&] (const TStreamId& streamId, const TStreamTraverseDataPtr& stream) {
                const auto* partitionStream = partitionStreams[index].FindPtr(streamId);
                if (!partitionStream) {
                    return;
                }

                if (partitionStream->SystemWatermark) {
                    stream->SystemWatermark = TSystemTimestamp(*partitionStream->SystemWatermark);
                }

                if (partitionStream->MinTriggerTimestamp) {
                    stream->MinTriggerTimestamp = TSystemTimestamp(*partitionStream->MinTriggerTimestamp);
                }

                stream->InflightMetrics->ReadyCount = partitionStream->ReadyCount;
            });
        }
    }

    //! One controller iteration: aggregation resolves ready watermarks, then the published watermarks are recorded.
    void Iterate(ui64 now)
    {
        FlowView->State->CurrentTimestamp = TSystemTimestamp(now);
        JobManager->AggregateTraverseData(FlowView);
        JobManager->UpdateWatermarkState(FlowView);
    }

    //! Records one sample per iteration: the input stream's system watermark 900 + 10 i and event watermark 500 + 100 i at 1000 + 10 i.
    void RecordHistory(int iterationCount)
    {
        for (int index = 0; index < iterationCount; ++index) {
            auto now = 1000 + 10 * index;
            FlowView->State->CurrentTimestamp = TSystemTimestamp(now);
            SetProducerWatermarks(/*systemWatermark*/ 900 + 10 * index, /*eventWatermark*/ 500 + 100 * index);
            // Old timers keep the advanced system watermarks of the timer streams low.
            TPartitionStreams streams;
            for (const auto& streamId : {TimerStreamId, EventTimerStreamId, SystemTimerStreamId}) {
                streams[streamId] = {.SystemWatermark = 100};
            }

            ASSERT_NO_FATAL_FAILURE(SetPartitionTraverseData({streams, streams}));
            Iterate(now);
        }
    }

    TStreamTraverseDataPtr GetStream(const TStreamId& streamId)
    {
        return GetOrCrash(FlowView->State->TraverseData->Streams, TStreamId(Format("%v/%v", ConsumerId, streamId)));
    }
};

TEST_F(TTimerReadyWatermarkTest, ResolvesCurrentTimeTimersPerPartition)
{
    PreparePipeline();
    // The first partition holds old future timers, the second one has a timer due since 700.
    ASSERT_NO_FATAL_FAILURE(SetPartitionTraverseData({
        {{TimerStreamId, {.SystemWatermark = 100, .MinTriggerTimestamp = 2000}}, {EventTimerStreamId, {.SystemWatermark = 800}}},
        {{TimerStreamId, {.SystemWatermark = 500, .MinTriggerTimestamp = 700}}, {EventTimerStreamId, {.SystemWatermark = 900}}},
    }));

    Iterate(/*now*/ 1000);

    auto timerStream = GetStream(TimerStreamId);
    EXPECT_EQ(timerStream->SystemWatermark, TSystemTimestamp(100));
    EXPECT_EQ(timerStream->ReadyWatermark, TSystemTimestamp(700));
    EXPECT_FALSE(timerStream->ReadyWatermarkUnknown);
    EXPECT_EQ(GetStream(EventTimerStreamId)->ReadyWatermark, TSystemTimestamp(800));
    EXPECT_FALSE(GetStream(EventTimerStreamId)->MinTriggerTimestamp);
    const auto& metrics = GetOrCrash(FlowView->EphemeralState->StreamTraverseDataMetrics, ConsumerId);
    EXPECT_EQ(GetOrCrash(metrics, TimerStreamId)->SystemWatermarkMinMaxDifference, 400);
    EXPECT_EQ(GetOrCrash(metrics, EventTimerStreamId)->SystemWatermarkMinMaxDifference, 100);
    EXPECT_EQ(GetOrCrash(metrics, TimerStreamId)->EventWatermarkMinMaxDifference, 0);
    EXPECT_FALSE(GetOrCrash(FlowView->State->TraverseData->Streams, InputStreamId)->ReadyWatermark);

    const auto& traverseData = FlowView->State->TraverseData;
    EXPECT_EQ(traverseData->UnitedTimerStream->ReadyWatermark, TSystemTimestamp(700));
    EXPECT_EQ(traverseData->UnitedStream->ReadyWatermark, TSystemTimestamp(700));
    EXPECT_FALSE(traverseData->UnitedKeyVisitorStream->ReadyWatermark);

    // The resolved value is part of the persisted traverse data.
    auto recovered = NYTree::ConvertTo<TPipelineTraverseDataPtr>(NYson::ConvertToYsonString(traverseData));
    EXPECT_EQ(GetOrCrash(recovered->Streams, TStreamId("timers/timer"))->ReadyWatermark, TSystemTimestamp(700));
}

TEST_F(TTimerReadyWatermarkTest, WindowReportsResolveEachPartitionBeforeMergingTimers)
{
    PreparePipeline();
    FlowView->State->Progress = New<TPipelineStatus>();
    const auto& execution = FlowView->State->ExecutionSpec;
    const auto& ids = GetOrCrash(execution->ExtendedPipelineSpec->GetValue()->Computations, ConsumerId)->AllStreamIds;
    TWindowObservations observations;
    auto& current = observations.PartitionReports[ConsumerId].Current;
    auto add = [&] (ui64 system, ui64 trigger) {
        auto report = New<TJobStatus>();
        for (const auto& streamId : ids) {
            GetOrCreateJobStream(report->mutable_stream_reports(), streamId.Underlying()).mutable_inflight_metrics();
        }
        auto& timer = GetOrCreateJobStream(report->mutable_stream_reports(), TimerStreamId.Underlying());
        timer.set_system_watermark(system);
        timer.set_min_trigger_timestamp(trigger);
        current.emplace(TPartitionId(TGuid::Create()), std::move(report));
    };
    add(100, 2000);
    add(500, 700);

    FinalizeWindowStatus(FlowView, observations, MakeWindowProgress(), FlowView->State->Progress);
    const auto& timer = GetOrCrash(FlowView->State->Progress->Streams, TStreamId("timers/timer"));
    EXPECT_EQ(timer->ReadyWatermark, TSystemTimestamp(700));
    EXPECT_EQ(timer->MinTriggerTimestamp, TSystemTimestamp(700));
    EXPECT_FALSE(timer->ReadyWatermarkUnknown);
    EXPECT_EQ(GetStream(TimerStreamId)->ReadyWatermark, timer->ReadyWatermark);
    EXPECT_EQ(GetOrCrash(FlowView->EphemeralState->StreamTraverseDataMetrics[ConsumerId], TimerStreamId)->SystemWatermarkMinMaxDifference, 400);
}

TEST_F(TTimerReadyWatermarkTest, WindowMetricsMatchTheStreamMajorFold)
{
    PreparePipeline();
    FlowView->State->Progress = New<TPipelineStatus>();
    const auto now = FlowView->State->CurrentTimestamp;
    const auto& execution = FlowView->State->ExecutionSpec;
    const auto& streamIds = GetOrCrash(execution->ExtendedPipelineSpec->GetValue()->Computations, ConsumerId)->AllStreamIds;
    TWindowObservations observations;
    auto& nodes = observations.PartitionReports[ConsumerId];
    for (int partitionIndex = 0; partitionIndex < 10; ++partitionIndex) {
        auto& report = nodes.Current[TPartitionId(TGuid::Create())];
        if (partitionIndex % 3 == 0) {
            continue;
        }
        report = New<TJobStatus>();
        for (const auto& streamId : streamIds) {
            const auto offset = streamId == TimerStreamId ? 5 : 45;
            auto& stream = GetOrCreateJobStream(report->mutable_stream_reports(), streamId.Underlying());
            stream.set_system_watermark(offset + partitionIndex);
            stream.set_event_watermark(offset - 1 + partitionIndex);
            stream.set_min_trigger_timestamp(offset + 2 * partitionIndex);
            auto* metrics = stream.mutable_inflight_metrics();
            if (partitionIndex % 2 == 0) {
                metrics->set_count(partitionIndex);
                metrics->set_byte_size(offset);
                metrics->set_unavailable_timestamp(partitionIndex);
            } else {
                metrics->set_ready_count(partitionIndex);
                metrics->set_idle_duration(TDuration::Seconds(partitionIndex).MicroSeconds());
                metrics->set_last_idle_timestamp(offset + partitionIndex);
            }
            metrics->set_processed_bytes_per_sec(partitionIndex == 1 ? 1e17 : offset);
        }
    }
    auto& future = nodes.Future[TimerStreamId];
    future.Metrics = New<TInflightMetrics>();
    future.Metrics->Count = 17;
    future.Metrics->ByteSize = 30;
    future.Bounds.MinEventTimestamp = TSystemTimestamp(801);
    future.Bounds.MinSystemTimestamp = TSystemTimestamp(853);

    auto expected = New<TInflightMetrics>();
    auto completed = MakeCompletedInflightMetrics();
    for (const auto& [_, report] : nodes.Current) {
        auto other = completed;
        if (report) {
            other = New<TInflightMetrics>();
            FromProto(other.Get(), FindJobStream(report->stream_reports(), TimerStreamId.Underlying())->inflight_metrics());
        }
        InPlaceMergeInflightMetrics(expected, other, EInflightMerge::Sum, /*allowPartial*/ true);
    }
    InPlaceMergeInflightMetrics(expected, future.Metrics, EInflightMerge::Sum, /*allowPartial*/ true);
    auto publish = [&] {
        FinalizeWindowStatus(FlowView, observations, MakeWindowProgress(), FlowView->State->Progress);
        return GetOrCrash(FlowView->State->Progress->Streams, TStreamId("timers/timer"));
    };
    const auto timer = publish();
    EXPECT_TRUE(NYTree::AreNodesEqual(NYTree::ConvertToNode(expected), NYTree::ConvertToNode(timer->InflightMetrics)));
    EXPECT_EQ(timer->MinTriggerTimestamp, TSystemTimestamp(7));
    EXPECT_EQ(timer->ReadyWatermark, TSystemTimestamp(7));
    EXPECT_FALSE(timer->ReadyWatermarkUnknown);
    const auto& spread = GetOrCrash(GetOrCrash(FlowView->EphemeralState->StreamTraverseDataMetrics, ConsumerId), TimerStreamId);
    EXPECT_EQ(spread->SystemWatermarkMinMaxDifference, now.Underlying() - 6);
    EXPECT_EQ(spread->EventWatermarkMinMaxDifference, now.Underlying() - 5);

    nodes.Current.clear();
    nodes.Future.clear();
    const auto empty = publish();
    EXPECT_TRUE(NYTree::AreNodesEqual(NYTree::ConvertToNode(New<TInflightMetrics>()), NYTree::ConvertToNode(empty->InflightMetrics)));
    EXPECT_FALSE(empty->MinTriggerTimestamp);
    EXPECT_EQ(empty->ReadyWatermark, now);
    EXPECT_FALSE(empty->ReadyWatermarkUnknown);
    EXPECT_EQ(timer->MinTriggerTimestamp, TSystemTimestamp(7));
    EXPECT_EQ(timer->ReadyWatermark, TSystemTimestamp(7));

    observations.PartitionReports.erase(ConsumerId);
    FlowView->EphemeralState->TraverseUncoveredComputations.insert(ConsumerId);
    FlowView->State->Progress->InputSystemWatermark = TSystemTimestamp(17);
    const auto uncovered = publish();
    EXPECT_EQ(uncovered->InflightMetrics, empty->InflightMetrics);
    EXPECT_FALSE(uncovered->ReadyWatermark);
    EXPECT_TRUE(uncovered->ReadyWatermarkUnknown);
    EXPECT_EQ(FlowView->State->Progress->InputSystemWatermark, TSystemTimestamp(17));
}

TEST_F(TTimerReadyWatermarkTest, PartitionWithoutTriggerTimestampUsesSystemWatermark)
{
    PreparePipeline();
    ASSERT_NO_FATAL_FAILURE(SetPartitionTraverseData({
        {{TimerStreamId, {.SystemWatermark = 100, .MinTriggerTimestamp = 2000}}},
        {{TimerStreamId, {.SystemWatermark = 500}}},
    }));

    Iterate(/*now*/ 1000);

    EXPECT_EQ(GetStream(TimerStreamId)->ReadyWatermark, TSystemTimestamp(500));
}

TEST_F(TTimerReadyWatermarkTest, NothingDueResolvesToNow)
{
    PreparePipeline();
    ASSERT_NO_FATAL_FAILURE(SetPartitionTraverseData({
        {{TimerStreamId, {.SystemWatermark = 100, .MinTriggerTimestamp = 2000}}},
        {{TimerStreamId, {.SystemWatermark = 500, .MinTriggerTimestamp = 1005}}},
    }));

    Iterate(/*now*/ 1000);

    EXPECT_EQ(GetStream(TimerStreamId)->ReadyWatermark, TSystemTimestamp(1000));
}

TEST_F(TTimerReadyWatermarkTest, ReadyWatermarkIsNotBelowAdvancedSystemWatermark)
{
    PreparePipeline();
    ASSERT_NO_FATAL_FAILURE(SetPartitionTraverseData({
        {{TimerStreamId, {.SystemWatermark = 100, .MinTriggerTimestamp = 2000}}},
        {{TimerStreamId, {.SystemWatermark = 500, .MinTriggerTimestamp = 700}}},
    }));
    Iterate(/*now*/ 1000);

    // The previous traverse holds a newer system watermark, so the advanced watermark exceeds the resolved one.
    auto& node = GetOrCrash(FlowView->State->TraverseData->Computations, ConsumerId);
    auto previousStream = GetOrCrash(node->Streams, TimerStreamId);
    previousStream->SystemWatermark = TSystemTimestamp(900);
    Iterate(/*now*/ 1000);

    auto timerStream = GetStream(TimerStreamId);
    EXPECT_EQ(timerStream->SystemWatermark, TSystemTimestamp(900));
    EXPECT_EQ(timerStream->ReadyWatermark, TSystemTimestamp(900));
}

TEST_F(TTimerReadyWatermarkTest, ResolvesEveryTimeTypeWithItsOwnSource)
{
    PreparePipeline();
    FlowView->State->WatermarkHistory->Event["unreferenced"].Append(/*instant*/ TSystemTimestamp(900), /*watermark*/ TSystemTimestamp(1), /*thinningFactor*/ 4);
    ASSERT_NO_FATAL_FAILURE(RecordHistory(/*iterationCount*/ 4));
    EXPECT_FALSE(FlowView->State->WatermarkHistory->Event.contains("unreferenced"));
    EXPECT_EQ(GetKeys(FlowView->State->WatermarkHistory->Event), std::vector{InputStreamId});
    EXPECT_EQ(GetKeys(FlowView->State->WatermarkHistory->System), std::vector{InputStreamId});

    // A new leader recovers the persisted history.
    FlowView->State->WatermarkHistory = NYTree::ConvertTo<TPipelineWatermarkHistoryPtr>(
        NYson::ConvertToYsonString(FlowView->State->WatermarkHistory));

    FlowView->State->CurrentTimestamp = TSystemTimestamp(1040);
    SetProducerWatermarks(/*systemWatermark*/ 940, /*eventWatermark*/ 900);
    ASSERT_NO_FATAL_FAILURE(SetPartitionTraverseData({
        {
            {TimerStreamId, {.SystemWatermark = 300, .MinTriggerTimestamp = 1015}},
            {EventTimerStreamId, {.SystemWatermark = 100, .MinTriggerTimestamp = 650}},
            {SystemTimerStreamId, {.SystemWatermark = 100, .MinTriggerTimestamp = 915}},
        },
        {
            {TimerStreamId, {.SystemWatermark = 300, .MinTriggerTimestamp = 2000}},
            {EventTimerStreamId, {.SystemWatermark = 200, .MinTriggerTimestamp = 2000}},
            {SystemTimerStreamId, {.SystemWatermark = 100, .MinTriggerTimestamp = 905}},
        },
    }));
    Iterate(/*now*/ 1040);

    // Current time: due at the trigger timestamp.
    EXPECT_EQ(GetStream(TimerStreamId)->ReadyWatermark, TSystemTimestamp(1015));
    // Event time: the input event watermark first reached 650 at 1020.
    EXPECT_EQ(GetStream(EventTimerStreamId)->ReadyWatermark, TSystemTimestamp(1020));
    // System time: 905 + 5 was first reached at 1010, earlier than 915 + 5 at 1020.
    EXPECT_EQ(GetStream(SystemTimerStreamId)->ReadyWatermark, TSystemTimestamp(1010));

    const auto& traverseData = FlowView->State->TraverseData;
    EXPECT_EQ(traverseData->UnitedTimerStream->ReadyWatermark, TSystemTimestamp(1010));
    EXPECT_FALSE(traverseData->UnitedTimerStream->ReadyWatermarkUnknown);
}

TEST_F(TTimerReadyWatermarkTest, KeyBeforeHistoryOmitsReadyWatermarkUntilResolvable)
{
    PreparePipeline();
    ASSERT_NO_FATAL_FAILURE(RecordHistory(/*iterationCount*/ 2));

    // The event watermark history starts at 500, so the trigger timestamp 400 cannot be resolved.
    FlowView->State->CurrentTimestamp = TSystemTimestamp(1020);
    SetProducerWatermarks(/*systemWatermark*/ 920, /*eventWatermark*/ 700);
    ASSERT_NO_FATAL_FAILURE(SetPartitionTraverseData({
        {{EventTimerStreamId, {.SystemWatermark = 100, .MinTriggerTimestamp = 400, .ReadyCount = 3}}, {SystemTimerStreamId, {.SystemWatermark = 800}}},
        {{EventTimerStreamId, {.SystemWatermark = 200, .MinTriggerTimestamp = 550, .ReadyCount = 2}}},
    }));
    Iterate(/*now*/ 1020);

    auto eventStream = GetStream(EventTimerStreamId);
    EXPECT_TRUE(eventStream->ReadyWatermarkUnknown);
    EXPECT_FALSE(eventStream->ReadyWatermark);
    EXPECT_EQ(eventStream->InflightMetrics->ReadyCount, 5);
    EXPECT_EQ(GetStream(SystemTimerStreamId)->ReadyWatermark, TSystemTimestamp(800));
    const auto& traverseData = FlowView->State->TraverseData;
    EXPECT_TRUE(traverseData->UnitedTimerStream->ReadyWatermarkUnknown);
    EXPECT_FALSE(traverseData->UnitedTimerStream->ReadyWatermark);
    EXPECT_TRUE(traverseData->UnitedStream->ReadyWatermarkUnknown);

    // Once the unresolvable timer is processed, the next aggregation resolves again: 550 was reached at 1010.
    FlowView->State->CurrentTimestamp = TSystemTimestamp(1030);
    ASSERT_NO_FATAL_FAILURE(SetPartitionTraverseData({
        {{EventTimerStreamId, {.SystemWatermark = 100, .MinTriggerTimestamp = 550}}},
        {},
    }));
    Iterate(/*now*/ 1030);

    eventStream = GetStream(EventTimerStreamId);
    EXPECT_FALSE(eventStream->ReadyWatermarkUnknown);
    EXPECT_EQ(eventStream->ReadyWatermark, TSystemTimestamp(1010));
    EXPECT_FALSE(FlowView->State->TraverseData->UnitedTimerStream->ReadyWatermarkUnknown);
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TJobBalancerTest, NoCpuMetrics)
{
    auto runTest = [&] (size_t workerCount, const std::vector<int>& partitionCounts) {
        Reset();
        std::vector<TComputationDescription> computationDescriptions;
        for (int partitionCount : partitionCounts) {
            computationDescriptions.push_back(TComputationDescription{partitionCount, {}});
        }
        PrepareBalancerTest(workerCount, computationDescriptions);
        DistributeJobs();
        CheckUniformLoad();
        int diameterPrev = GetMinMaxDiffJobCount();
        DistributeJobs();
        if (FlowView->State->ExecutionSpec->Layout->GetUpdated() != 0) {
            int diameterCur = GetMinMaxDiffJobCount();
            ASSERT_LT(diameterCur, diameterPrev) << "Computations were already well-balanced, further actions must improve overall distribution";
        }
    };

    runTest(3, {12, 13, 14});
    runTest(4, {9, 25, 36, 49, 64, 81});
    runTest(5, {120, 121, 122, 123});
    auto range20 = std::views::iota(1, 20);
    runTest(7, std::vector<int>(range20.begin(), range20.end()));
}

TEST_F(TJobBalancerTest, TrivialCpuMetrics)
{
    auto runTest = [&] (size_t workerCount, const std::vector<int>& partitionCounts) {
        Reset();
        std::vector<TComputationDescription> computationDescriptions;
        for (int partitionCount : partitionCounts) {
            computationDescriptions.push_back(TComputationDescription{partitionCount, {}});
        }
        PrepareBalancerTest(workerCount, computationDescriptions);
        SetCpuLoadUniform();
        DistributeJobs();
        CheckUniformLoad();

        Reset();
        PrepareBalancerTest(workerCount, computationDescriptions);
        DistributeJobs();
        CheckUniformLoad();
        SetCpuLoadUniform();
        double diameterPrev = GetMinMaxDiffCpuLoad();
        DistributeJobs();
        if (FlowView->State->ExecutionSpec->Layout->GetUpdated() != 0) {
            double diameterCur = GetMinMaxDiffCpuLoad();
            ASSERT_LT(diameterCur, diameterPrev) << "Computations were already well-balanced, further actions must improve overall distribution";
        }
    };

    runTest(3, {12, 13, 14});
    runTest(4, {9, 25, 36, 49, 64, 81});
    runTest(5, {120, 121, 122, 123});
    auto range20 = std::views::iota(1, 20);
    runTest(7, std::vector<int>(range20.begin(), range20.end()));
}

//! Many single-partition computations start piled on one worker; the rest of the workers are empty.
//! Deep (slow) balancing must spread them out. The per-worker count target for a one-partition
//! computation is 1/N, so floor(target.Count * rebalance_count_exceeded_allowed) = floor(1/N * 1.2)
//! used to round to 0, which made the slow move-acceptance gate reject every destination and froze
//! the imbalance. With the cap floored at one partition per worker, the moves are accepted and the
//! partitions spread.
TEST_F(TJobBalancerTest, SlowBalancingSpreadsConcentratedOnePartitionComputations)
{
    constexpr int computationCount = 40;
    std::vector<TComputationDescription> computationDescriptions(computationCount, TComputationDescription{/*PartitionCount*/ 1, {}});

    // Start with a single worker so every partition is forced onto it.
    PrepareBalancerTest(/*workerCount*/ 1, computationDescriptions);
    DistributeJobs();
    SetCpuLoadUniform();
    ASSERT_EQ(GetOrDefault(GetJobCountOnWorker(), GetWorkerAddress(0), 0), computationCount);

    // Add seven empty workers; an even spread is five partitions per worker.
    constexpr int totalWorkers = 8;
    FlowView->State->StartMutation();
    for (int i = 1; i < totalWorkers; ++i) {
        auto worker = New<NFlow::TWorker>();
        worker->RpcAddress = GetWorkerAddress(i);
        FlowView->State->Workers[worker->RpcAddress] = worker;
    }
    FlowView->State->CommitMutation();
    WorkerCount = totalWorkers;

    // Give deep balancing many iterations to converge.
    for (int i = 0; i < 30; ++i) {
        SetCpuLoadUniform();
        DistributeJobs();
    }

    int maxOnWorker = std::ranges::max(MapValues(GetJobCountOnWorker()));
    ASSERT_LE(maxOnWorker, computationCount / totalWorkers + 1)
        << "deep balancing left " << maxOnWorker << " of " << computationCount
        << " single-partition computations piled on one worker";
}

TEST_F(TJobBalancerTest, SpreadJobsWithEqualLoadScores)
{
    for (auto state : {EPartitionState::Executing, EPartitionState::Completing, EPartitionState::Interrupting}) {
        SCOPED_TRACE(ToString(state));
        Reset();
        PrepareBalancerTest(4, std::vector<TComputationDescription>(40, {.PartitionCount = 1}));

        if (state == EPartitionState::Executing) {
            // With memory as the only resource, new jobs have no load estimates.
            auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
            dynamicSpec->JobManager->BalanceWeights[EBalanceResource::Cpu] = 0.;
            dynamicSpec->JobManager->BalanceWeights[EBalanceResource::Memory] = 1.;
            JobManager->Reconfigure(dynamicSpec);
        } else {
            const auto& layout = FlowView->State->ExecutionSpec->Layout;
            FlowView->State->StartMutation();
            for (const auto& id : GetPartitionIds()) {
                auto partition = CloneYsonStruct(GetOrCrash(layout->Partitions, id));
                partition->State = state;
                layout->UpdatePartition(partition);
            }
            FlowView->State->CommitMutation();
        }

        DistributeJobs();
        auto counts = GetJobCountOnWorker();
        for (int i = 0; i < WorkerCount; ++i) {
            EXPECT_EQ(counts[GetWorkerAddress(i)], 10);
        }
    }
}

//! Many computations with a single partition each. Per-computation balance is trivial (one
//! partition), but the partitions must still be spread across all workers. The fast-path stray
//! distribution used to pick a worker by this-computation load only, which cannot distinguish
//! workers when every computation has one partition, so they all piled onto a single worker. The
//! fix scores candidate workers by the deep-balancing measure (overall load plus this computation's),
//! so the partitions spread evenly.
TEST_F(TJobBalancerTest, StrayManyOnePartitionComputations)
{
    constexpr int workerCount = 8;
    constexpr int computationCount = 80;
    std::vector<TComputationDescription> computationDescriptions(computationCount, TComputationDescription{/*PartitionCount*/ 1, {}});
    PrepareBalancerTest(workerCount, computationDescriptions);

    // Give every (still stray) partition the same CPU load so the CPU-aware balancer has a real
    // per-worker signal while distributing stray partitions.
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        auto status = New<TPartitionJobStatus>();
        status->CurrentJobStatus = New<TJobStatus>();
        ToProto(status->CurrentJobStatus->mutable_job_id(), GetCurrentJobId(partitionId));
        status->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_10m(BaseCpuLoad);
        status->CurrentJobStatus->set_start_time((TInstant::Now() - TDuration::Hours(1)).MicroSeconds());
        FlowView->Feedback->PartitionJobStatuses[partitionId] = status;
    }

    DistributeJobs();

    // Count jobs on every worker, including ones that received none.
    auto jobCounts = GetJobCountOnWorker();
    int maxCount = 0;
    int minCount = computationCount;
    for (int i = 0; i < workerCount; ++i) {
        int count = GetOrDefault(jobCounts, GetWorkerAddress(i), 0);
        maxCount = std::max(maxCount, count);
        minCount = std::min(minCount, count);
    }
    ASSERT_LE(maxCount - minCount, 1)
        << "one-partition computations are not spread across workers: max=" << maxCount << " min=" << minCount;
}

//! Memory-weighted balancing: two workers hold two partitions each (CPU perfectly even), but both
//! memory-heavy partitions sit on the same worker. With a nonzero memory weight the balancer must
//! notice the memory imbalance (including in the even-load gate, where CPU is even) and swap a
//! heavy partition with a light one. With default weights (memory = 0) the same layout must be
//! left untouched — see the control test below.
TEST_F(TJobBalancerTest, MemoryWeightedBalancingSpreadsMemoryHeavyPartitions)
{
    constexpr double HeavyMemory = 1e10;
    constexpr double LightMemory = 1e9;

    PrepareBalancerTest(/*workerCount*/ 2, {TComputationDescription{/*PartitionCount*/ 4, {}}});
    DistributeJobs();
    SetCpuLoadUniform();
    DistributeJobs();
    ASSERT_EQ(GetMinMaxDiffJobCount(), 0) << "Expected an even 2+2 initial placement";

    // Make both partitions of worker 0 memory-heavy and both partitions of worker 1 light.
    THashMap<TPartitionId, double> memoryByPartition;
    for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
        memoryByPartition[job->PartitionId] = job->WorkerAddress == GetWorkerAddress(0) ? HeavyMemory : LightMemory;
    }

    auto setLoads = [&] {
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            auto status = New<TPartitionJobStatus>();
            status->CurrentJobStatus = New<TJobStatus>();
            ToProto(status->CurrentJobStatus->mutable_job_id(), jobId);
            status->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_10m(BaseCpuLoad);
            status->CurrentJobStatus->mutable_performance_metrics()->set_memory_usage_30s(memoryByPartition.at(job->PartitionId));
            status->CurrentJobStatus->set_start_time((TInstant::Now() - TDuration::Hours(1)).MicroSeconds());
            FlowView->Feedback->PartitionJobStatuses[job->PartitionId] = status;
        }
    };

    auto memoryDiff = [&] {
        THashMap<std::string, double> memoryOnWorker;
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            memoryOnWorker[job->WorkerAddress] += memoryByPartition.at(job->PartitionId);
        }
        const auto& range = memoryOnWorker | std::views::values;
        return std::ranges::max(range) - std::ranges::min(range);
    };
    ASSERT_GE(memoryDiff(), HeavyMemory) << "Test setup must produce a memory imbalance";

    // Weight memory in and enable the production even-load gate: CPU is perfectly even, so only
    // the memory measures can open it.
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->BalanceWeights[EBalanceResource::Memory] = 1.0;
        dynamicSpec->JobManager->DisableEvenLoadGate = std::nullopt;
        JobManager->Reconfigure(dynamicSpec);
    }

    for (int i = 0; i < 30; ++i) {
        setLoads();
        DistributeJobs();
    }

    EXPECT_LE(memoryDiff(), HeavyMemory - LightMemory)
        << "Memory-weighted balancing must split the memory-heavy partitions across workers";
}

TEST_F(TJobBalancerTest, WorkerSpreadIncludesIdleWorkers)
{
    PrepareEvenPlacement();
    auto bytesByPartition = SplitByWorker(/*onWorker0*/ 1_GB, /*elsewhere*/ 1_GB);

    FlowView->State->StartMutation();
    for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
        job->WorkerAddress = GetWorkerAddress(0);
        job->WorkerIncarnationId = GetOrCrash(FlowView->State->Workers, job->WorkerAddress)->IncarnationId;
    }
    FlowView->State->CommitMutation();

    EXPECT_EQ(GetWorkerSpread(bytesByPartition), 4_GB);
}

TEST_F(TJobBalancerTest, MemoryWeightedBalancingCountsBufferDemand)
{
    constexpr i64 UniformMemory = 1_GB;
    constexpr i64 HeavyDemand = 10_GB;
    constexpr i64 LightDemand = 1_GB;

    PrepareEvenPlacement();
    auto demandByPartition = SplitByWorker(/*onWorker0*/ HeavyDemand, /*elsewhere*/ LightDemand);

    // The measured memory is even everywhere, so only the demand can open the even-load gate.
    BalanceWithMemoryWeight([&] (const TJobPtr& job, const TJobStatusPtr& status) {
        status->mutable_performance_metrics()->set_memory_usage_30s(UniformMemory);
        GetInputBufferLimit(status, "input").set_demand(GetOrCrash(demandByPartition, job->PartitionId));
    });

    EXPECT_EQ(GetMinMaxDiffJobCount(), 0) << "The workers must still hold two partitions each";
    EXPECT_EQ(GetWorkerSpread(demandByPartition), 0)
        << "Buffer demand must count as memory and split the buffer-hungry partitions across workers";
}

TEST_F(TJobBalancerTest, MemoryWeightedBalancingAddsBufferDemandToMeasuredMemory)
{
    constexpr i64 HalfMemory = 5_GB;
    constexpr i64 FullMemory = 10_GB;

    PrepareEvenPlacement();
    auto initialWorkerByPartition = GetWorkerByPartition();
    auto memoryByPartition = SplitByWorker(/*onWorker0*/ HalfMemory, /*elsewhere*/ FullMemory);

    BalanceWithMemoryWeight([&] (const TJobPtr& job, const TJobStatusPtr& status) {
        i64 memory = GetOrCrash(memoryByPartition, job->PartitionId);
        status->mutable_performance_metrics()->set_memory_usage_30s(memory);
        GetInputBufferLimit(status, "input").set_demand(FullMemory - memory);
    });

    EXPECT_EQ(GetWorkerByPartition(), initialWorkerByPartition)
        << "Measured memory and buffer demand must add up to the same total on both workers";
}

TEST_F(TJobBalancerTest, MemoryWeightedBalancingSumsOnlyInputBufferDemand)
{
    constexpr i64 UniformMemory = 1_GB;
    constexpr i64 HeavyDemand = 10_GB;
    constexpr i64 LightDemand = 1_GB;

    PrepareEvenPlacement();
    auto initialWorkerByPartition = GetWorkerByPartition();
    auto firstDemandByPartition = SplitByWorker(/*onWorker0*/ HeavyDemand, /*elsewhere*/ 4_GB);
    auto secondDemandByPartition = SplitByWorker(/*onWorker0*/ LightDemand, /*elsewhere*/ 7_GB);
    auto residentByPartition = SplitByWorker(/*onWorker0*/ 9_GB, /*elsewhere*/ LightDemand);
    auto outputByPartition = SplitByWorker(/*onWorker0*/ HeavyDemand, /*elsewhere*/ LightDemand);

    BalanceWithMemoryWeight([&] (const TJobPtr& job, const TJobStatusPtr& status) {
        status->mutable_performance_metrics()->set_memory_usage_30s(UniformMemory);
        auto& first = GetInputBufferLimit(status, "first");
        first.set_demand(GetOrCrash(firstDemandByPartition, job->PartitionId));
        first.set_used(GetOrCrash(residentByPartition, job->PartitionId));
        auto& second = GetInputBufferLimit(status, "second");
        second.set_demand(GetOrCrash(secondDemandByPartition, job->PartitionId));
        second.set_used(LightDemand);
        auto& output = (*(*status->mutable_output_limits())[std::string(OutputBufferBytesLimitType)].mutable_streams())["output"];
        output.set_demand(GetOrCrash(outputByPartition, job->PartitionId));
        output.set_used(GetOrCrash(outputByPartition, job->PartitionId));
    });

    EXPECT_EQ(GetWorkerByPartition(), initialWorkerByPartition)
        << "Equal total input demand must preserve placement regardless of resident and output bytes";
}

TEST_F(TJobBalancerTest, MemoryWeightedBalancingChargesOverriddenStreamsWhatTheyHold)
{
    constexpr i64 UniformMemory = 1_GB;
    constexpr i64 HeavyUsed = 10_GB;
    constexpr i64 LightUsed = 1_GB;

    PrepareEvenPlacement();
    auto usedByPartition = SplitByWorker(/*onWorker0*/ HeavyUsed, /*elsewhere*/ LightUsed);

    BalanceWithMemoryWeight([&] (const TJobPtr& job, const TJobStatusPtr& status) {
        status->mutable_performance_metrics()->set_memory_usage_30s(UniformMemory);
        GetInputBufferLimit(status, "input").set_used(GetOrCrash(usedByPartition, job->PartitionId));
    });

    EXPECT_EQ(GetMinMaxDiffJobCount(), 0) << "The workers must still hold two partitions each";
    EXPECT_EQ(GetWorkerSpread(usedByPartition), 0)
        << "An overridden stream must be charged its resident bytes and split across the workers";
}

TEST_F(TJobBalancerTest, MemoryWeightedBalancingChargesResidentBytesAboveDemand)
{
    constexpr i64 UniformMemory = 1_GB;
    constexpr i64 UniformDemand = 1_GB;
    constexpr i64 HeavyUsed = 10_GB;
    constexpr i64 LightUsed = 1_GB;

    PrepareEvenPlacement();
    auto usedByPartition = SplitByWorker(/*onWorker0*/ HeavyUsed, /*elsewhere*/ LightUsed);

    BalanceWithMemoryWeight([&] (const TJobPtr& job, const TJobStatusPtr& status) {
        status->mutable_performance_metrics()->set_memory_usage_30s(UniformMemory);
        auto& input = GetInputBufferLimit(status, "input");
        input.set_demand(UniformDemand);
        input.set_used(GetOrCrash(usedByPartition, job->PartitionId));
    });

    EXPECT_EQ(GetMinMaxDiffJobCount(), 0) << "The workers must still hold two partitions each";
    EXPECT_EQ(GetWorkerSpread(usedByPartition), 0)
        << "Resident bytes above the demand must be charged and split across the workers";
}

TEST_F(TJobBalancerTest, MemoryWeightedBalancingIgnoresBufferLimitWithoutDemand)
{
    constexpr i64 UniformMemory = 1_GB;
    constexpr i64 HeavyLimit = 10_GB;
    constexpr i64 LightLimit = 1_GB;

    PrepareEvenPlacement();
    auto limitByPartition = SplitByWorker(/*onWorker0*/ HeavyLimit, /*elsewhere*/ LightLimit);

    BalanceWithMemoryWeight([&] (const TJobPtr& job, const TJobStatusPtr& status) {
        status->mutable_performance_metrics()->set_memory_usage_30s(UniformMemory);
        GetInputBufferLimit(status, "input").set_limit(GetOrCrash(limitByPartition, job->PartitionId));
    });

    EXPECT_EQ(GetMinMaxDiffJobCount(), 0) << "The workers must still hold two partitions each";
    EXPECT_GE(GetWorkerSpread(limitByPartition), HeavyLimit) << "A buffer limit with no demand behind it must not move jobs";
}

TEST_F(TJobBalancerTest, MemoryWeightedBalancingIgnoresBufferDemandWithoutMemoryMetrics)
{
    constexpr i64 HeavyDemand = 10_GB;
    constexpr i64 LightDemand = 1_GB;

    PrepareEvenPlacement();
    auto demandByPartition = SplitByWorker(/*onWorker0*/ HeavyDemand, /*elsewhere*/ LightDemand);

    BalanceWithMemoryWeight([&] (const TJobPtr& job, const TJobStatusPtr& status) {
        GetInputBufferLimit(status, "input").set_demand(GetOrCrash(demandByPartition, job->PartitionId));
    });

    EXPECT_EQ(GetMinMaxDiffJobCount(), 0) << "The workers must still hold two partitions each";
    EXPECT_GE(GetWorkerSpread(demandByPartition), HeavyDemand)
        << "Demand alone must not make a partition with no memory metric look measured";
}

//! A CPU-unweighted config ({cpu: 0, memory: 1}) is allowed by the spec and must balance by memory
//! alone: bottleneck routing must not fall back to the zero-weighted CPU.
TEST_F(TJobBalancerTest, CpuUnweightedConfigBalancesByMemory)
{
    constexpr double HeavyMemory = 1e10;
    constexpr double LightMemory = 1e9;

    PrepareBalancerTest(/*workerCount*/ 2, {TComputationDescription{/*PartitionCount*/ 4, {}}});
    DistributeJobs();
    SetCpuLoadUniform();
    DistributeJobs();
    ASSERT_EQ(GetMinMaxDiffJobCount(), 0) << "Expected an even 2+2 initial placement";

    THashMap<TPartitionId, double> memoryByPartition;
    for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
        memoryByPartition[job->PartitionId] = job->WorkerAddress == GetWorkerAddress(0) ? HeavyMemory : LightMemory;
    }

    auto setLoads = [&] {
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            auto status = New<TPartitionJobStatus>();
            status->CurrentJobStatus = New<TJobStatus>();
            ToProto(status->CurrentJobStatus->mutable_job_id(), jobId);
            status->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_10m(BaseCpuLoad);
            status->CurrentJobStatus->mutable_performance_metrics()->set_memory_usage_30s(memoryByPartition.at(job->PartitionId));
            status->CurrentJobStatus->set_start_time((TInstant::Now() - TDuration::Hours(1)).MicroSeconds());
            FlowView->Feedback->PartitionJobStatuses[job->PartitionId] = status;
        }
    };

    auto memoryDiff = [&] {
        THashMap<std::string, double> memoryOnWorker;
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            memoryOnWorker[job->WorkerAddress] += memoryByPartition.at(job->PartitionId);
        }
        const auto& range = memoryOnWorker | std::views::values;
        return std::ranges::max(range) - std::ranges::min(range);
    };
    ASSERT_GE(memoryDiff(), HeavyMemory) << "Test setup must produce a memory imbalance";

    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->BalanceWeights[EBalanceResource::Cpu] = 0.0;
        dynamicSpec->JobManager->BalanceWeights[EBalanceResource::Memory] = 1.0;
        JobManager->Reconfigure(dynamicSpec);
    }

    for (int i = 0; i < 30; ++i) {
        setLoads();
        DistributeJobs();
    }

    EXPECT_LE(memoryDiff(), HeavyMemory - LightMemory)
        << "A CPU-unweighted config must still split the memory-heavy partitions across workers";
}

//! Warm-up protection is a property of the job, not of the resource that asks for the move: with
//! {cpu: 0, memory: 1} a job older than the fresh-job exception whose CPU rate has not matured stays
//! where it is even though its memory is known, and moves once the rate matures.
TEST_F(TJobBalancerTest, WarmupProtectionHoldsMemoryOnlyMovesUntilCpuMetricsMature)
{
    constexpr double HeavyMemory = 1e10;
    constexpr double LightMemory = 1e9;

    PrepareBalancerTest(/*workerCount*/ 2, {TComputationDescription{/*PartitionCount*/ 4, {}}});
    DistributeJobs();
    SetCpuLoadUniform();
    DistributeJobs();
    ASSERT_EQ(GetMinMaxDiffJobCount(), 0) << "Expected an even 2+2 initial placement";

    THashMap<TPartitionId, double> memoryByPartition;
    for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
        memoryByPartition[job->PartitionId] = job->WorkerAddress == GetWorkerAddress(0) ? HeavyMemory : LightMemory;
    }

    auto setLoads = [&] (std::optional<double> cpuUsage10m, TDuration jobAge, bool metricsSteadyPending) {
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            auto status = SetJobStatus(job->PartitionId, cpuUsage10m, TInstant::Now() - jobAge, TInstant::Now() - jobAge);
            status->mutable_performance_metrics()->set_memory_usage_30s(memoryByPartition.at(job->PartitionId));
            status->mutable_performance_metrics()->set_metrics_steady_pending(metricsSteadyPending);
        }
    };

    auto memoryDiff = [&] {
        THashMap<std::string, double> memoryOnWorker;
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            memoryOnWorker[job->WorkerAddress] += memoryByPartition.at(job->PartitionId);
        }
        const auto& range = memoryOnWorker | std::views::values;
        return std::ranges::max(range) - std::ranges::min(range);
    };
    ASSERT_GE(memoryDiff(), HeavyMemory) << "Test setup must produce a memory imbalance";

    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->BalanceWeights[EBalanceResource::Cpu] = 0.0;
        dynamicSpec->JobManager->BalanceWeights[EBalanceResource::Memory] = 1.0;
        JobManager->Reconfigure(dynamicSpec);
    }

    // Five minutes in: past the fresh-job exception, the 10-minute rate has not appeared yet.
    for (int i = 0; i < 30; ++i) {
        setLoads(std::nullopt, TDuration::Minutes(5), /*metricsSteadyPending*/ false);
        DistributeJobs();
    }
    EXPECT_GE(memoryDiff(), HeavyMemory) << "Memory known, CPU rate absent: the jobs must not move";

    // Fifteen minutes in: the rate exists but still describes the first iteration.
    for (int i = 0; i < 30; ++i) {
        setLoads(BaseCpuLoad, TDuration::Minutes(15), /*metricsSteadyPending*/ true);
        DistributeJobs();
    }
    EXPECT_GE(memoryDiff(), HeavyMemory) << "A rate of initialization work must not unlock the move";

    // Half an hour in: the rate is steady and a window has passed since it appeared.
    for (int i = 0; i < 30; ++i) {
        setLoads(BaseCpuLoad, TDuration::Minutes(30), /*metricsSteadyPending*/ false);
        DistributeJobs();
    }
    EXPECT_LE(memoryDiff(), HeavyMemory - LightMemory)
        << "Mature jobs must be spread by memory";
}

//! Cross-computation memory relief for single-partition computations. Four computations of one
//! partition each are placed two-and-two on two workers (CPU and count perfectly even), but both
//! memory-heavy partitions sit on the same worker. A single-partition computation cannot be balanced
//! within itself (nothing to swap), and the count-based overcount kick is blind to it, so only the
//! worker-centric resource relief in the slow path can even the memory out. With default weights
//! (memory = 0) the same layout must be left untouched (control test below).
TEST_F(TJobBalancerTest, MemoryReliefSpreadsSinglePartitionComputations)
{
    constexpr double HeavyMemory = 1e10;
    constexpr double LightMemory = 1e9;

    std::vector<TComputationDescription> computationDescriptions(4, TComputationDescription{/*PartitionCount*/ 1, {}});
    PrepareBalancerTest(/*workerCount*/ 2, computationDescriptions);
    DistributeJobs();
    SetCpuLoadUniform();
    DistributeJobs();
    ASSERT_EQ(GetMinMaxDiffJobCount(), 0) << "Expected an even 2+2 initial placement";

    // Whatever landed on worker 0 is memory-heavy, worker 1 is light: a pure memory imbalance with
    // even CPU and even count.
    THashMap<TPartitionId, double> memoryByPartition;
    for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
        memoryByPartition[job->PartitionId] = job->WorkerAddress == GetWorkerAddress(0) ? HeavyMemory : LightMemory;
    }

    auto setLoads = [&] {
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            auto status = New<TPartitionJobStatus>();
            status->CurrentJobStatus = New<TJobStatus>();
            ToProto(status->CurrentJobStatus->mutable_job_id(), jobId);
            status->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_10m(BaseCpuLoad);
            status->CurrentJobStatus->mutable_performance_metrics()->set_memory_usage_30s(memoryByPartition.at(job->PartitionId));
            status->CurrentJobStatus->set_start_time((TInstant::Now() - TDuration::Hours(1)).MicroSeconds());
            FlowView->Feedback->PartitionJobStatuses[job->PartitionId] = status;
        }
    };

    auto memoryDiff = [&] {
        THashMap<std::string, double> memoryOnWorker;
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            memoryOnWorker[job->WorkerAddress] += memoryByPartition.at(job->PartitionId);
        }
        const auto& range = memoryOnWorker | std::views::values;
        return std::ranges::max(range) - std::ranges::min(range);
    };
    ASSERT_GE(memoryDiff(), HeavyMemory) << "Test setup must produce a memory imbalance";

    // Weight memory in and enable the production even-load gate: CPU is even, so only the memory
    // measures can open it.
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->BalanceWeights[EBalanceResource::Memory] = 1.0;
        dynamicSpec->JobManager->DisableEvenLoadGate = std::nullopt;
        JobManager->Reconfigure(dynamicSpec);
    }

    for (int i = 0; i < 30; ++i) {
        setLoads();
        DistributeJobs();
    }

    EXPECT_LE(memoryDiff(), HeavyMemory - LightMemory)
        << "Worker-centric memory relief must spread the memory-heavy single-partition computations";
}

//! A computation capped on the destination worker must not block the memory relief for other
//! computations: the top candidate (12G, its computation already at the destination's count cap)
//! is skipped and the next candidate (10G, another computation with room) moves instead.
TEST_F(TJobBalancerTest, MemoryReliefSkipsCappedComputationCandidate)
{
    constexpr double Gigabyte = 1e9;

    // Computation 0: two partitions split across the workers (so the destination is at its count
    // cap for it); computation 1: two partitions, both on worker 0.
    PrepareBalancerTest(
        /*workerCount*/ 2,
        {
            TComputationDescription{/*PartitionCount*/ 2, {}},
            TComputationDescription{/*PartitionCount*/ 2, {}},
        });

    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->BalanceWeights[EBalanceResource::Memory] = 1.0;
        JobManager->Reconfigure(dynamicSpec);
    }

    THashMap<TComputationId, std::vector<TPartitionId>> partitionsByComputation;
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        partitionsByComputation[partition->ComputationId].push_back(partitionId);
    }
    for (auto& [computationId, partitions] : partitionsByComputation) {
        std::ranges::sort(partitions);
    }
    const auto& capped = partitionsByComputation.at(GetComputationId(0));
    const auto& movable = partitionsByComputation.at(GetComputationId(1));

    // Memory per partition and initial pinning: worker 0 holds 12G (capped computation) + 10G +
    // 0.5G, worker 1 holds the capped computation's other 8G partition.
    THashMap<TPartitionId, double> memoryByPartition;
    THashMap<TPartitionId, std::string> pinnedWorker;
    memoryByPartition[capped[0]] = 12 * Gigabyte;
    pinnedWorker[capped[0]] = GetWorkerAddress(0);
    memoryByPartition[capped[1]] = 8 * Gigabyte;
    pinnedWorker[capped[1]] = GetWorkerAddress(1);
    memoryByPartition[movable[0]] = 10 * Gigabyte;
    pinnedWorker[movable[0]] = GetWorkerAddress(0);
    memoryByPartition[movable[1]] = 0.5 * Gigabyte;
    pinnedWorker[movable[1]] = GetWorkerAddress(0);

    {
        FlowView->State->StartMutation();
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        for (const auto& [partitionId, workerAddress] : pinnedWorker) {
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->WorkerAddress = workerAddress;
            job->WorkerIncarnationId = FlowView->State->Workers.at(workerAddress)->IncarnationId;
            job->PartitionId = partitionId;
            layout->CreateJob(job);
        }
        FlowView->State->CommitMutation();
    }

    auto setLoads = [&] {
        for (const auto& [partitionId, memory] : memoryByPartition) {
            auto status = New<TPartitionJobStatus>();
            status->CurrentJobStatus = New<TJobStatus>();
            ToProto(status->CurrentJobStatus->mutable_job_id(), GetCurrentJobId(partitionId));
            status->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_10m(BaseCpuLoad);
            status->CurrentJobStatus->mutable_performance_metrics()->set_memory_usage_30s(memory);
            status->CurrentJobStatus->set_start_time((TInstant::Now() - TDuration::Hours(1)).MicroSeconds());
            FlowView->Feedback->PartitionJobStatuses[partitionId] = status;
        }
    };

    auto memoryDiff = [&] {
        THashMap<std::string, double> memoryOnWorker;
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            memoryOnWorker[job->WorkerAddress] += memoryByPartition.at(job->PartitionId);
        }
        const auto& range = memoryOnWorker | std::views::values;
        return std::ranges::max(range) - std::ranges::min(range);
    };
    ASSERT_GE(memoryDiff(), 14 * Gigabyte) << "Test setup must produce a memory imbalance";

    auto workerOf = [&] (const TPartitionId& partitionId) {
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        return layout->Jobs.at(*layout->Partitions.at(partitionId)->CurrentJobId)->WorkerAddress;
    };

    for (int i = 0; i < 5; ++i) {
        setLoads();
        DistributeJobs();
    }

    EXPECT_EQ(workerOf(movable[0]), GetWorkerAddress(1))
        << "The 10G partition of the uncapped computation must move despite the capped 12G candidate";
    EXPECT_EQ(workerOf(capped[0]), GetWorkerAddress(0))
        << "The capped computation's partition must stay in place";
    EXPECT_LE(memoryDiff(), 6 * Gigabyte)
        << "Relief must narrow the memory spread by moving the uncapped candidate";
}

//! A slow-balancing buffer kept from the previous round may move a partition that the memory
//! relief of this round has already moved in the emulation; applying the stale buffer must not
//! crash the balancer (YT_VERIFY in #TDistributionEmulation::DelPartition).
TEST_F(TJobBalancerTest, MemoryReliefDoesNotClashWithPersistedSlowActions)
{
    constexpr double Gigabyte = 1e9;

    // Computation 0: a CPU-heavy partition on worker 0 and a light one on worker 1. Computation 1:
    // one partition per worker with equal CPU, so its CPU deviation is zero and the slow path
    // (which picks a computation with probability proportional to its deviation) can only pick
    // computation 0, whose only relief of worker 0 is moving the heavy partition; the bulk
    // partition on worker 0 makes that move narrow the memory spread as well.
    PrepareBalancerTest(
        /*workerCount*/ 2,
        {
            TComputationDescription{/*PartitionCount*/ 2, {}},
            TComputationDescription{/*PartitionCount*/ 2, {}},
        },
        /*exceedCountAllowed*/ 2);

    THashMap<TComputationId, std::vector<TPartitionId>> partitionsByComputation;
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        partitionsByComputation[partition->ComputationId].push_back(partitionId);
    }
    for (auto& [computationId, partitions] : partitionsByComputation) {
        std::ranges::sort(partitions);
    }
    const auto heavyId = partitionsByComputation.at(GetComputationId(0))[0];
    const auto lightId = partitionsByComputation.at(GetComputationId(0))[1];
    const auto bulkId = partitionsByComputation.at(GetComputationId(1))[0];
    const auto ballastId = partitionsByComputation.at(GetComputationId(1))[1];

    THashMap<TPartitionId, std::pair<double, double>> loadByPartition = {
        {heavyId, {10 * BaseCpuLoad, 10 * Gigabyte}},
        {lightId, {BaseCpuLoad, Gigabyte}},
        {bulkId, {BaseCpuLoad, 5 * Gigabyte}},
        {ballastId, {BaseCpuLoad, Gigabyte}},
    };
    THashMap<TPartitionId, std::string> pinnedWorker = {
        {heavyId, GetWorkerAddress(0)},
        {lightId, GetWorkerAddress(1)},
        {bulkId, GetWorkerAddress(0)},
        {ballastId, GetWorkerAddress(1)},
    };
    {
        FlowView->State->StartMutation();
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        for (const auto& [partitionId, workerAddress] : pinnedWorker) {
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->WorkerAddress = workerAddress;
            job->WorkerIncarnationId = FlowView->State->Workers.at(workerAddress)->IncarnationId;
            job->PartitionId = partitionId;
            layout->CreateJob(job);
        }
        FlowView->State->CommitMutation();
    }

    auto setLoads = [&] {
        for (const auto& [partitionId, load] : loadByPartition) {
            auto status = New<TPartitionJobStatus>();
            status->CurrentJobStatus = New<TJobStatus>();
            ToProto(status->CurrentJobStatus->mutable_job_id(), GetCurrentJobId(partitionId));
            status->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_30s(load.first);
            status->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_10m(load.first);
            status->CurrentJobStatus->mutable_performance_metrics()->set_memory_usage_30s(load.second);
            status->CurrentJobStatus->set_start_time((TInstant::Now() - TDuration::Hours(1)).MicroSeconds());
            FlowView->Feedback->PartitionJobStatuses[partitionId] = status;
        }
    };

    // The first round ends (the 50 ms sync period) before the slow path may apply its buffer
    // (the per-computation minimum time is longer than the round), so the CPU move of the heavy
    // partition is kept for the next round. Nothing else may move: the job counts are even.
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->RebalanceActionMinTime = TDuration::MilliSeconds(60);
        JobManager->Reconfigure(dynamicSpec);
    }
    setLoads();
    DistributeJobs();
    {
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        ASSERT_EQ(layout->Jobs.size(), layout->Partitions.size());
        for (const auto& [partitionId, workerAddress] : pinnedWorker) {
            ASSERT_EQ(layout->Jobs.at(*layout->Partitions.at(partitionId)->CurrentJobId)->WorkerAddress, workerAddress)
                << "The first round must keep its slow actions buffered";
        }
    }

    // Now the memory relief of the next round moves the same heavy partition first.
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->BalanceWeights[EBalanceResource::Memory] = 1.0;
        JobManager->Reconfigure(dynamicSpec);
    }
    for (int i = 0; i < 5; ++i) {
        setLoads();
        DistributeJobs();
    }

    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    EXPECT_EQ(layout->Jobs.size(), layout->Partitions.size());
    EXPECT_EQ(layout->Jobs.at(*layout->Partitions.at(heavyId)->CurrentJobId)->WorkerAddress, GetWorkerAddress(1))
        << "The heavy partition must end up on the light worker";
}

//! A jobless partition of another worker group must not release this group's rebalance buffer:
//! the async balancer used to pull its accumulated moves on any stray partition in the layout, so
//! every worker lost in one group triggered a wave of moves in the other.
TEST_F(TJobBalancerTest, ForeignStrayPartitionsDoNotReleaseTheRebalanceBuffer)
{
    const TWorkerGroupId balancedGroup("balanced");
    const TWorkerGroupId strayGroup("stray");

    // The balanced group has two workers; the stray group has a computation but no worker, so its
    // partition stays jobless for the whole test.
    PrepareBalancerTest(
        {TWorkerGroupDescription{/*WorkerCount*/ 2, {balancedGroup}}},
        {
            TComputationDescription{/*PartitionCount*/ 2, {}, balancedGroup},
            TComputationDescription{/*PartitionCount*/ 1, {}, strayGroup},
        },
        /*exceedCountAllowed*/ 2,
        /*timeToBalance*/ TDuration::MilliSeconds(50),
        /*cpuAwareBalancer*/ true,
        /*asyncBalancer*/ true);

    std::vector<TPartitionId> balancedPartitions;
    std::optional<TPartitionId> strayPartition;
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        if (partition->ComputationId == GetComputationId(0)) {
            balancedPartitions.push_back(partitionId);
        } else {
            strayPartition = partitionId;
        }
    }
    ASSERT_EQ(balancedPartitions.size(), 2u);
    ASSERT_TRUE(strayPartition.has_value());

    // Both partitions of the balanced group start on worker 0, so its slow path buffers a move.
    {
        FlowView->State->StartMutation();
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        for (const auto& partitionId : balancedPartitions) {
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->WorkerAddress = GetWorkerAddress(0);
            job->WorkerIncarnationId = FlowView->State->Workers.at(GetWorkerAddress(0))->IncarnationId;
            job->PartitionId = partitionId;
            layout->CreateJob(job);
        }
        FlowView->State->CommitMutation();
    }
    // The async loop keeps reading the feedback it was pushed, so install a new one as the
    // controller does instead of changing the pushed one in place.
    auto setLoads = [&] {
        auto feedback = New<TFlowFeedback>();
        for (const auto& partitionId : balancedPartitions) {
            auto status = New<TPartitionJobStatus>();
            status->CurrentJobStatus = New<TJobStatus>();
            ToProto(status->CurrentJobStatus->mutable_job_id(), GetCurrentJobId(partitionId));
            status->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_30s(BaseCpuLoad);
            status->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_10m(BaseCpuLoad);
            status->CurrentJobStatus->set_start_time((TInstant::Now() - TDuration::Hours(1)).MicroSeconds());
            feedback->PartitionJobStatuses[partitionId] = status;
        }
        FlowView->Feedback = std::move(feedback);
    };
    auto distribute = [&] {
        FlowView->State->StartMutation();
        JobManager->DistributeJobs(FlowView);
        FlowView->State->CommitMutation();
        CompleteGracefulMoves();
    };

    // A group without workers would otherwise stop the whole pipeline as under-provisioned.
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->MinimumWorkerCount = 0;
        JobManager->Reconfigure(dynamicSpec);
    }
    // The pipeline never gets in sync here, so the only way the buffer could be released is a
    // stray partition, and the only stray belongs to the other group. The async loop sleeps a
    // second before its first snapshot, so give it time to buffer the move before the pulls.
    setLoads();
    distribute();
    NConcurrency::TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(1500));
    for (int i = 0; i < 6; ++i) {
        setLoads();
        distribute();
        NConcurrency::TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(200));
    }
    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    ASSERT_FALSE(layout->Partitions.at(*strayPartition)->CurrentJobId.has_value());
    EXPECT_EQ(GetJobCountOnWorker(GetComputationId(0))[GetWorkerAddress(0)], 2)
        << "A stray partition of another group must not release the buffered move";

    // Control: once the stray group gets a worker, its own stray is placed as usual.
    {
        auto worker = New<NFlow::TWorker>();
        worker->RpcAddress = GetWorkerAddress(2);
        worker->Groups = {strayGroup};
        FlowView->State->Workers[worker->RpcAddress] = worker;
    }
    // The new group's async loop takes a second before its first snapshot, longer under sanitizers.
    auto deadline = TInstant::Now() + TDuration::Seconds(15);
    while (!layout->Partitions.at(*strayPartition)->CurrentJobId.has_value() && TInstant::Now() < deadline) {
        distribute();
        NConcurrency::TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(100));
    }
    EXPECT_TRUE(layout->Partitions.at(*strayPartition)->CurrentJobId.has_value())
        << "The stray group must place its own stray partition";
}

//! Memory relief must converge on more than two workers: three heavy single-partition computations
//! piled on one worker of three spread out until the extremes are within tolerance.
TEST_F(TJobBalancerTest, MemoryReliefConvergesAcrossThreeWorkers)
{
    constexpr double Gigabyte = 1e9;

    std::vector<TComputationDescription> computationDescriptions(6, TComputationDescription{/*PartitionCount*/ 1, {}});
    PrepareBalancerTest(/*workerCount*/ 3, computationDescriptions);

    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->BalanceWeights[EBalanceResource::Memory] = 1.0;
        JobManager->Reconfigure(dynamicSpec);
    }

    // Worker 0 gets three 10G partitions, worker 1 two 1G partitions, worker 2 one 1G partition.
    std::vector<TPartitionId> partitionIds;
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        partitionIds.push_back(partitionId);
    }
    std::ranges::sort(partitionIds);
    THashMap<TPartitionId, double> memoryByPartition;
    THashMap<TPartitionId, std::string> pinnedWorker;
    for (int i = 0; i < std::ssize(partitionIds); ++i) {
        memoryByPartition[partitionIds[i]] = (i < 3 ? 10 : 1) * Gigabyte;
        pinnedWorker[partitionIds[i]] = GetWorkerAddress(i < 3 ? 0 : (i < 5 ? 1 : 2));
    }

    {
        FlowView->State->StartMutation();
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        for (const auto& [partitionId, workerAddress] : pinnedWorker) {
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->WorkerAddress = workerAddress;
            job->WorkerIncarnationId = FlowView->State->Workers.at(workerAddress)->IncarnationId;
            job->PartitionId = partitionId;
            layout->CreateJob(job);
        }
        FlowView->State->CommitMutation();
    }

    auto setLoads = [&] {
        for (const auto& [partitionId, memory] : memoryByPartition) {
            auto status = New<TPartitionJobStatus>();
            status->CurrentJobStatus = New<TJobStatus>();
            ToProto(status->CurrentJobStatus->mutable_job_id(), GetCurrentJobId(partitionId));
            status->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_10m(BaseCpuLoad);
            status->CurrentJobStatus->mutable_performance_metrics()->set_memory_usage_30s(memory);
            status->CurrentJobStatus->set_start_time((TInstant::Now() - TDuration::Hours(1)).MicroSeconds());
            FlowView->Feedback->PartitionJobStatuses[partitionId] = status;
        }
    };

    auto memoryDiff = [&] {
        THashMap<std::string, double> memoryOnWorker;
        for (const auto& [workerAddress, worker] : FlowView->State->Workers) {
            memoryOnWorker[workerAddress] = 0.;
        }
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            memoryOnWorker[job->WorkerAddress] += memoryByPartition.at(job->PartitionId);
        }
        const auto& range = memoryOnWorker | std::views::values;
        return std::ranges::max(range) - std::ranges::min(range);
    };
    ASSERT_GE(memoryDiff(), 29 * Gigabyte) << "Test setup must produce a memory imbalance";

    for (int i = 0; i < 5; ++i) {
        setLoads();
        DistributeJobs();
    }

    EXPECT_LE(memoryDiff(), 3 * Gigabyte)
        << "Relief must spread the heavy partitions across all three workers";
}

//! The overcount kick fires on the count trigger, but must pick the eviction along the worker's
//! most overloaded weighted resource: on a memory-choked worker the memory monster goes first, not
//! whatever partition happens to match the CPU fit (all partitions here have identical CPU).
TEST_F(TJobBalancerTest, OvercountKickEvictsAlongOverloadedResource)
{
    constexpr double MonsterMemory = 16e9;
    constexpr double LightMemory = 1e9;

    PrepareBalancerTest(/*workerCount*/ 2, {TComputationDescription{/*PartitionCount*/ 5, {}}});

    // Weight memory in before any placement happens. Neutralize the slow path (its improvement
    // threshold becomes unreachable) so the final placement is attributable to the kick alone.
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->BalanceWeights[EBalanceResource::Memory] = 1.0;
        dynamicSpec->JobManager->RebalanceTargetDeviation = 1e9;
        JobManager->Reconfigure(dynamicSpec);
    }

    // Assign four partitions (including the future memory monster) to worker 0 and one to
    // worker 1: worker 0 is over the count cap (target 2.5, cap floor(2.5)+1 = 3), so the kick
    // must evict exactly one of its partitions.
    std::vector<TPartitionId> partitionIds;
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        partitionIds.push_back(partitionId);
    }
    std::ranges::sort(partitionIds);
    TPartitionId monsterId = partitionIds[0];
    {
        FlowView->State->StartMutation();
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        for (int i = 0; i < std::ssize(partitionIds); ++i) {
            std::string workerAddress = GetWorkerAddress(i < 4 ? 0 : 1);
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->WorkerAddress = workerAddress;
            job->WorkerIncarnationId = FlowView->State->Workers.at(workerAddress)->IncarnationId;
            job->PartitionId = partitionIds[i];
            layout->CreateJob(job);
        }
        FlowView->State->CommitMutation();
    }

    // Uniform CPU (so the CPU fit cannot distinguish partitions), one memory monster on worker 0.
    for (const auto& partitionId : partitionIds) {
        auto status = New<TPartitionJobStatus>();
        status->CurrentJobStatus = New<TJobStatus>();
        ToProto(status->CurrentJobStatus->mutable_job_id(), GetCurrentJobId(partitionId));
        status->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_10m(BaseCpuLoad);
        status->CurrentJobStatus->mutable_performance_metrics()->set_memory_usage_30s(partitionId == monsterId ? MonsterMemory : LightMemory);
        status->CurrentJobStatus->set_start_time((TInstant::Now() - TDuration::Hours(1)).MicroSeconds());
        FlowView->Feedback->PartitionJobStatuses[partitionId] = status;
    }

    DistributeJobs();

    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    const auto& monster = layout->Partitions.at(monsterId);
    ASSERT_TRUE(monster->CurrentJobId.has_value());
    EXPECT_EQ(layout->Jobs.at(*monster->CurrentJobId)->WorkerAddress, GetWorkerAddress(1))
        << "The kick must evict the memory monster from the memory-overloaded worker";
    EXPECT_EQ(GetMinMaxDiffJobCount(), 1) << "Exactly one partition must have been kicked";
}

//! Shape-aware stray placement (fast path, phase 1): worker 0 already runs a CPU-heavy resident,
//! worker 1 a memory-heavy one. Of the two stray partitions the CPU-heavy one must land on the
//! CPU-free worker 1 and the memory-heavy one on the memory-free worker 0. The old CPU-only fit
//! could not tell these strays' placements apart.
TEST_F(TJobBalancerTest, StrayPlacementRoutesByPartitionShape)
{
    constexpr double HeavyMemory = 16e9;
    constexpr double LightMemory = 1e6;
    constexpr double CpuFactor = 4.0;

    // Computations: 0 = resident CPU hog, 1 = resident memory hog, 2 = the two strays.
    PrepareBalancerTest(
        /*workerCount*/ 2,
        {
            TComputationDescription{/*PartitionCount*/ 1, {}},
            TComputationDescription{/*PartitionCount*/ 1, {}},
            TComputationDescription{/*PartitionCount*/ 2, {}},
        });

    // Weight memory in and neutralize the slow path so the placement is phase-1's alone.
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->BalanceWeights[EBalanceResource::Memory] = 1.0;
        dynamicSpec->JobManager->RebalanceTargetDeviation = 1e9;
        JobManager->Reconfigure(dynamicSpec);
    }

    // Pin the residents: computation 0 on worker 0, computation 1 on worker 1.
    THashMap<TComputationId, std::vector<TPartitionId>> partitionsByComputation;
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        partitionsByComputation[partition->ComputationId].push_back(partitionId);
    }
    {
        FlowView->State->StartMutation();
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        for (int i = 0; i < 2; ++i) {
            std::string workerAddress = GetWorkerAddress(i);
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->WorkerAddress = workerAddress;
            job->WorkerIncarnationId = FlowView->State->Workers.at(workerAddress)->IncarnationId;
            job->PartitionId = partitionsByComputation.at(GetComputationId(i))[0];
            layout->CreateJob(job);
        }
        FlowView->State->CommitMutation();
    }

    auto strays = partitionsByComputation.at(GetComputationId(2));
    std::ranges::sort(strays);
    TPartitionId strayCpuHeavy = strays[0];
    TPartitionId strayMemoryHeavy = strays[1];

    auto setLoad = [&] (const TPartitionId& partitionId, double cpu, double memory) {
        auto status = New<TPartitionJobStatus>();
        status->CurrentJobStatus = New<TJobStatus>();
        ToProto(status->CurrentJobStatus->mutable_job_id(), GetCurrentJobId(partitionId));
        status->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_10m(cpu);
        status->CurrentJobStatus->mutable_performance_metrics()->set_memory_usage_30s(memory);
        status->CurrentJobStatus->set_start_time((TInstant::Now() - TDuration::Hours(1)).MicroSeconds());
        FlowView->Feedback->PartitionJobStatuses[partitionId] = status;
    };
    setLoad(partitionsByComputation.at(GetComputationId(0))[0], CpuFactor * BaseCpuLoad, LightMemory);
    setLoad(partitionsByComputation.at(GetComputationId(1))[0], BaseCpuLoad, HeavyMemory);
    setLoad(strayCpuHeavy, CpuFactor * BaseCpuLoad, LightMemory);
    setLoad(strayMemoryHeavy, BaseCpuLoad, HeavyMemory);

    DistributeJobs();

    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    auto workerOf = [&] (const TPartitionId& partitionId) {
        const auto& partition = layout->Partitions.at(partitionId);
        return layout->Jobs.at(*partition->CurrentJobId)->WorkerAddress;
    };
    EXPECT_EQ(workerOf(strayCpuHeavy), GetWorkerAddress(1))
        << "The CPU-heavy stray must land on the worker free of CPU load";
    EXPECT_EQ(workerOf(strayMemoryHeavy), GetWorkerAddress(0))
        << "The memory-heavy stray must land on the worker free of memory load";
}

//! Slow-balancing swap partner selection follows the moved partition's bottleneck resource.
//! Counts are at the cap on both workers (moves are rejected), so only swaps can fix the memory
//! imbalance, and all partitions have identical CPU: only the memory-routed partner search finds
//! the partner whose size actually evens the memory out. Expected converged state: one 8G
//! partition swapped for the 5G one, memory 17G/8G -> 14G/11G, and no further profitable swaps.
TEST_F(TJobBalancerTest, SlowBalancingSwapPartnerFollowsBottleneckResource)
{
    constexpr double Gigabyte = 1e9;

    // Computations: 0 and 1 are balanced background residents, 2 is the swap-only playground.
    PrepareBalancerTest(
        /*workerCount*/ 2,
        {
            TComputationDescription{/*PartitionCount*/ 1, {}},
            TComputationDescription{/*PartitionCount*/ 1, {}},
            TComputationDescription{/*PartitionCount*/ 5, {}},
        });

    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->BalanceWeights[EBalanceResource::Memory] = 1.0;
        JobManager->Reconfigure(dynamicSpec);
    }

    THashMap<TComputationId, std::vector<TPartitionId>> partitionsByComputation;
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        partitionsByComputation[partition->ComputationId].push_back(partitionId);
    }
    auto playground = partitionsByComputation.at(GetComputationId(2));
    std::ranges::sort(playground);

    // Memory per playground partition; the first two (the 8G ones) go to worker 0, the rest to
    // worker 1. The count target is 2.5 per worker, so worker 1 (3 partitions) is at the movement
    // cap and worker 0 (2 partitions) reaches it after any move: swaps are the only way out.
    THashMap<TPartitionId, double> memoryByPartition;
    THashMap<TPartitionId, std::string> pinnedWorker;
    const std::vector<double> playgroundMemory{8 * Gigabyte, 8 * Gigabyte, 5 * Gigabyte, 1 * Gigabyte, 1 * Gigabyte};
    for (int i = 0; i < std::ssize(playground); ++i) {
        memoryByPartition[playground[i]] = playgroundMemory[i];
        pinnedWorker[playground[i]] = GetWorkerAddress(i < 2 ? 0 : 1);
    }
    for (int i = 0; i < 2; ++i) {
        const auto& residentId = partitionsByComputation.at(GetComputationId(i))[0];
        memoryByPartition[residentId] = 1 * Gigabyte;
        pinnedWorker[residentId] = GetWorkerAddress(i);
    }

    {
        FlowView->State->StartMutation();
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        for (const auto& [partitionId, workerAddress] : pinnedWorker) {
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->WorkerAddress = workerAddress;
            job->WorkerIncarnationId = FlowView->State->Workers.at(workerAddress)->IncarnationId;
            job->PartitionId = partitionId;
            layout->CreateJob(job);
        }
        FlowView->State->CommitMutation();
    }

    auto setLoads = [&] {
        for (const auto& [partitionId, memory] : memoryByPartition) {
            auto status = New<TPartitionJobStatus>();
            status->CurrentJobStatus = New<TJobStatus>();
            ToProto(status->CurrentJobStatus->mutable_job_id(), GetCurrentJobId(partitionId));
            status->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_10m(BaseCpuLoad);
            status->CurrentJobStatus->mutable_performance_metrics()->set_memory_usage_30s(memory);
            status->CurrentJobStatus->set_start_time((TInstant::Now() - TDuration::Hours(1)).MicroSeconds());
            FlowView->Feedback->PartitionJobStatuses[partitionId] = status;
        }
    };

    auto memoryDiff = [&] {
        THashMap<std::string, double> memoryOnWorker;
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            memoryOnWorker[job->WorkerAddress] += memoryByPartition.at(job->PartitionId);
        }
        const auto& range = memoryOnWorker | std::views::values;
        return std::ranges::max(range) - std::ranges::min(range);
    };
    ASSERT_EQ(memoryDiff(), 9 * Gigabyte) << "Test setup must produce the expected memory imbalance";

    for (int i = 0; i < 10; ++i) {
        setLoads();
        DistributeJobs();
    }

    // The 8G <-> 5G swap brings the memory diff from 9G down to 3G; the CPU-blind partner choice
    // hits a 1G partition instead, which converges worse.
    EXPECT_LE(memoryDiff(), 3 * Gigabyte)
        << "Swap partner search must be routed by the partition's bottleneck resource";
    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    const auto& fiveGigPartition = layout->Partitions.at(playground[2]);
    ASSERT_TRUE(fiveGigPartition->CurrentJobId.has_value());
    EXPECT_EQ(layout->Jobs.at(*fiveGigPartition->CurrentJobId)->WorkerAddress, GetWorkerAddress(0))
        << "The 5G partition is the memory-routed swap partner and must have moved to worker 0";
}

//! Control for the test above: the same memory-imbalanced (but CPU-even) layout with the default
//! weights (memory = 0) must not be touched at all — the memory dimension is invisible.
TEST_F(TJobBalancerTest, MemoryUnweightedBalancingIgnoresMemory)
{
    constexpr double HeavyMemory = 1e10;
    constexpr double LightMemory = 1e9;

    PrepareBalancerTest(/*workerCount*/ 2, {TComputationDescription{/*PartitionCount*/ 4, {}}});
    DistributeJobs();
    SetCpuLoadUniform();
    DistributeJobs();
    ASSERT_EQ(GetMinMaxDiffJobCount(), 0) << "Expected an even 2+2 initial placement";

    THashMap<TPartitionId, double> memoryByPartition;
    for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
        memoryByPartition[job->PartitionId] = job->WorkerAddress == GetWorkerAddress(0) ? HeavyMemory : LightMemory;
    }

    auto setLoads = [&] {
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            auto status = New<TPartitionJobStatus>();
            status->CurrentJobStatus = New<TJobStatus>();
            ToProto(status->CurrentJobStatus->mutable_job_id(), jobId);
            status->CurrentJobStatus->mutable_performance_metrics()->set_cpu_usage_10m(BaseCpuLoad);
            status->CurrentJobStatus->mutable_performance_metrics()->set_memory_usage_30s(memoryByPartition.at(job->PartitionId));
            status->CurrentJobStatus->set_start_time((TInstant::Now() - TDuration::Hours(1)).MicroSeconds());
            FlowView->Feedback->PartitionJobStatuses[job->PartitionId] = status;
        }
    };

    auto currentPlacement = [&] {
        THashMap<TPartitionId, std::string> result;
        for (const auto& [jobId, job] : FlowView->State->ExecutionSpec->Layout->Jobs) {
            result[job->PartitionId] = job->WorkerAddress;
        }
        return result;
    };

    // Default weights ({cpu: 1, memory: 0}), production even-load gate: CPU is even, memory has
    // zero weight, so the gate must stay closed and nothing may move.
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->DisableEvenLoadGate = std::nullopt;
        JobManager->Reconfigure(dynamicSpec);
    }

    auto placementBefore = currentPlacement();
    for (int i = 0; i < 10; ++i) {
        setLoads();
        DistributeJobs();
    }

    EXPECT_EQ(currentPlacement(), placementBefore)
        << "With zero memory weight the memory imbalance must be invisible to the balancer";
}

TEST_F(TJobBalancerTest, SlowWorker)
{
    auto runTest = [&] (size_t workerCount, const std::vector<int>& partitionCounts, int slowWorkerSize, double slowWorkerFactor, TDuration slowBalancingTime = TDuration::MilliSeconds(400)) {
        Reset();
        std::vector<TComputationDescription> computationDescriptions;
        for (int partitionCount : partitionCounts) {
            computationDescriptions.push_back(TComputationDescription{partitionCount, {}});
        }
        std::set<std::string> slowWorkers;
        for (int i = 0; i < slowWorkerSize; ++i) {
            slowWorkers.insert(GetWorkerAddress(i));
        }
        PrepareBalancerTest(workerCount, computationDescriptions);
        FlowView->CurrentDynamicSpec->GetValue()->JobManager->WorkerCoefMode = EWorkerCoefMode::Legacy;
        DistributeJobs();
        for (int iteration = 0; iteration < 5; ++iteration) {
            SetCpuLoadSlowWorker(slowWorkers, slowWorkerFactor);
            DistributeJobs();
        }
        CheckSlowWorkerLoad(slowWorkers, slowWorkerFactor);

        Reset();
        PrepareBalancerTest(workerCount, computationDescriptions, 1.2, slowBalancingTime);
        FlowView->CurrentDynamicSpec->GetValue()->JobManager->WorkerCoefMode = EWorkerCoefMode::Legacy;
        DistributeJobs();
        SetCpuLoadUniform();
        DistributeJobs();
        for (int iteration = 0; iteration < 10; ++iteration) {
            SetCpuLoadSlowWorker(slowWorkers, slowWorkerFactor);
            DistributeJobs();
        }
        CheckSlowWorkerLoad(slowWorkers, slowWorkerFactor);
    };

    runTest(3, {60, 61, 62}, 1, 1.5);
#if !defined(_tsan_enabled_)
    // Disable some test to avoid timeouts with tsan build.
    runTest(5, {120, 121, 122, 123, 124}, 1, 2);
    runTest(10, {120, 121}, 3, 1.5, TDuration::MilliSeconds(400));
#endif
}

TEST_F(TJobBalancerTest, DeviatingPartitionsStrict)
{
    auto runTest = [&] (size_t workerCount, const std::vector<TComputationDescription>& descriptions, TDuration slowBalancingTime = TDuration::MilliSeconds(50), double expectedDiff = BaseCpuLoad) {
        Reset();
        PrepareBalancerTest(workerCount, descriptions, 1, slowBalancingTime * SanitizerSlowdown);
        DistributeJobs();
        InitializeCpuLoadDeviatingPartitions();
        BalanceDeviatingPartitionsUntilEven(expectedDiff);
    };

    // For this test we don't want any unpredictable actions by the balancer.
    // THerefore we set RebalanceCountExceedAllowed to 1 and make all computations' but one's partitions counts divisible by worker count.
    // Reasonbly small counts of partitions on other computation allow us to safely assume that no kicks will be permissible even with slightly elevated workercoef.
    // Therefore we ensure that slow balancer can only perform swaps on the computations featuring deviating partitions.
    // Thus, we can determine the what the optimal result would look like.
    runTest(3, {{12, {}}, {18, {}}, {14, {{3, 2}}}});
    runTest(7, {{14, {}}, {21, {{14, 3}}}, {14, {}}}, TDuration::MilliSeconds(100));
}

TEST_F(TJobBalancerTest, DeviatingPartitionsNotStrict)
{
    auto runTest = [&] (size_t workerCount, const std::vector<TComputationDescription>& descriptions, TDuration slowBalancingTime = TDuration::MilliSeconds(50), double expectedDiff = BaseCpuLoad) {
        Reset();
        PrepareBalancerTest(workerCount, descriptions, 1.2, slowBalancingTime * SanitizerSlowdown);
        DistributeJobs();
        InitializeCpuLoadDeviatingPartitions();
        BalanceDeviatingPartitionsUntilEven(expectedDiff);
    };

    // As opposed to the previous test, here we absolutely allow for the possibility of kicks by fast balancing or moves by slow balancing.
    // Thus, we cannot anymore assume that global optimum should be reached.
    // The expected min/max difference is therefore picked heuristically.
    // We just want to "lock" the expected behaviour of balancer on certain scenarios to get alarmed in case that changes.
    // This does not mean, however, that under no circumstances can valid modifications cause this test to fail.
    runTest(3, {{12, {}}, {13, {}}, {14, {{3, 2}}}}, TDuration::MilliSeconds(100), BaseCpuLoad * 2);
    runTest(5, {{20, {{4, 2}}}, {13, {{4, 2}}}, {11, {{1, 3}}}}, TDuration::MilliSeconds(100), BaseCpuLoad * 2);
}

TEST_F(TJobBalancerTest, OldBalancing)
{
    auto runTest = [&] (size_t workerCount, const std::vector<int>& partitionCounts) {
        Reset();
        std::vector<TComputationDescription> computationDescriptions;
        for (int partitionCount : partitionCounts) {
            computationDescriptions.push_back(TComputationDescription{partitionCount, {}});
        }
        PrepareBalancerTest(workerCount, computationDescriptions, 1, TDuration::MilliSeconds(50), false);
        DistributeJobs();
        CheckUniformLoad();
        DistributeJobs();
        ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->GetUpdated(), 0);
    };

    runTest(3, {12, 13, 14});
    runTest(4, {9, 25, 36, 49, 64, 81});
    runTest(5, {120, 121, 122, 123});
    auto range20 = std::views::iota(1, 20);
    runTest(7, std::vector<int>(range20.begin(), range20.end()));
}

//! A moved partition keeps its weight while its new job has no 10-minute rate yet: the balancer
//! reads the partition's history instead of the young job's 30-second rate or the computation average.
TEST_F(TJobBalancerTest, HistoryHoldsPartitionWeightUntilMetricsMature)
{
    Reset();
    PrepareBalancerTest(3, {{30, {}}});
    DistributeJobs();
    SetCpuLoadUniformWithUnitWorkerCoefs();

    auto partitionIds = GetPartitionIds();
    auto heavyId = partitionIds[0];
    auto otherId = partitionIds[1];
    SetMetricsHistory(heavyId, GetJob(heavyId)->WorkerAddress, 20 * BaseCpuLoad);
    SetJobStatus(heavyId, /*cpuUsage10m*/ std::nullopt, /*startTime*/ TInstant::Now());

    auto complexities = GetComplexities();
    EXPECT_NEAR(complexities.at(heavyId) / complexities.at(otherId), 20.0, 1e-6);

    // A 10-minute rate of a first iteration that outlived the window is initialization, not weight.
    SetJobStatus(heavyId, 40 * BaseCpuLoad)->mutable_performance_metrics()->set_metrics_steady_pending(true);
    complexities = GetComplexities();
    EXPECT_NEAR(complexities.at(heavyId) / complexities.at(otherId), 20.0, 1e-6);
    SetJobStatus(heavyId, /*cpuUsage10m*/ std::nullopt, /*startTime*/ TInstant::Now());

    // Legacy mode falls back to the young job's 30-second rate.
    FlowView->CurrentDynamicSpec->GetValue()->JobManager->BalancerMetricsSource = EBalancerMetricsSource::Job;
    complexities = GetComplexities();
    EXPECT_NEAR(complexities.at(heavyId) / complexities.at(otherId), 2.0, 1e-6);
}

//! During the window after the 10-minute rate appears the history and the job's own rate are
//! blended linearly; without a metrics start time the switch is immediate.
TEST_F(TJobBalancerTest, MetricsSwitchBlendsHistoryAndJobRate)
{
    Reset();
    PrepareBalancerTest(3, {{30, {}}});
    DistributeJobs();
    SetCpuLoadUniformWithUnitWorkerCoefs();

    auto partitionIds = GetPartitionIds();
    auto heavyId = partitionIds[0];
    auto otherId = partitionIds[1];
    SetMetricsHistory(heavyId, GetJob(heavyId)->WorkerAddress, 20 * BaseCpuLoad);

    auto ratioWithStart = [&] (TDuration age) {
        SetJobStatus(heavyId, 10 * BaseCpuLoad, TInstant::Now() - age, TInstant::Now() - age);
        auto complexities = GetComplexities();
        return complexities.at(heavyId) / complexities.at(otherId);
    };
    EXPECT_NEAR(ratioWithStart(TDuration::Minutes(10)), 20.0, 1e-3);
    EXPECT_NEAR(ratioWithStart(TDuration::Minutes(15)), 15.0, 1e-3);
    EXPECT_NEAR(ratioWithStart(TDuration::Minutes(25)), 10.0, 1e-6);

    SetJobStatus(heavyId, 10 * BaseCpuLoad, TInstant::Now() - TDuration::Minutes(5));
    auto complexities = GetComplexities();
    EXPECT_NEAR(complexities.at(heavyId) / complexities.at(otherId), 10.0, 1e-6);
}

//! After a full restart no partition has a job, yet the saved history gives real complexities.
TEST_F(TJobBalancerTest, HistoryGivesComplexitiesWithoutJobs)
{
    Reset();
    PrepareBalancerTest(3, {{30, {}}});

    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    std::vector<TPartitionId> heavy;
    std::vector<TPartitionId> light;
    int index = 0;
    for (const auto& [partitionId, _] : layout->Partitions) {
        (index++ % 2 == 0 ? heavy : light).push_back(partitionId);
    }
    for (const auto& partitionId : heavy) {
        SetMetricsHistory(partitionId, GetWorkerAddress(0), 3 * BaseCpuLoad);
    }
    for (const auto& partitionId : light) {
        SetMetricsHistory(partitionId, GetWorkerAddress(1), BaseCpuLoad);
    }

    auto complexities = GetComplexities();
    for (const auto& partitionId : heavy) {
        EXPECT_NEAR(complexities.at(partitionId) / complexities.at(light.front()), 3.0, 1e-6);
    }
}

//! History measured on worker A is normalized by A's coefficient even after the partition has
//! moved to worker B, and the blend with B's own rate uses B's coefficient.
TEST_F(TJobBalancerTest, HistoryIsNormalizedByMeasurementWorker)
{
    Reset();
    PrepareBalancerTest(2, {{6, {}}});
    FlowView->CurrentDynamicSpec->GetValue()->JobManager->WorkerCoefMode = EWorkerCoefMode::Legacy;
    DistributeJobs();

    // Worker 0 is the slow one: its mature partitions burn twice the CPU of worker 1's, which
    // the legacy coefficient formula turns into k0 = 1.25 and k1 = 0.625.
    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    std::optional<TPartitionId> movedId;
    for (const auto& [partitionId, _] : layout->Partitions) {
        const auto& worker = GetJob(partitionId)->WorkerAddress;
        if (!movedId && worker == GetWorkerAddress(1)) {
            movedId = partitionId;
            continue;
        }
        SetJobStatus(partitionId, worker == GetWorkerAddress(0) ? 2 * BaseCpuLoad : BaseCpuLoad);
    }
    ASSERT_TRUE(movedId);
    auto partitionIds = GetPartitionIds();
    auto otherId = partitionIds[0] == *movedId ? partitionIds[1] : partitionIds[0];

    // Measured on the slow worker 0 while equally complex: history alone must give the same
    // complexity. The job itself is old enough not to drag the legacy coefficients towards 1;
    // only its rate counters are young.
    SetMetricsHistory(*movedId, GetWorkerAddress(0), 2 * BaseCpuLoad);
    SetJobStatus(*movedId, /*cpuUsage10m*/ std::nullopt);
    auto complexities = GetComplexities();
    EXPECT_NEAR(complexities.at(*movedId) / complexities.at(otherId), 1.0, 1e-6);

    // Halfway through the switch: history 4x on worker 0 normalizes to 2x, the job's own rate on
    // worker 1 to 1x, and the computation coefficient is built from the blend, giving 1.5x.
    SetMetricsHistory(*movedId, GetWorkerAddress(0), 4 * BaseCpuLoad);
    SetJobStatus(*movedId, BaseCpuLoad, TInstant::Now() - TDuration::Hours(1), TInstant::Now() - TDuration::Minutes(15));
    complexities = GetComplexities();
    EXPECT_NEAR(complexities.at(*movedId) / complexities.at(otherId), 1.5, 1e-3);
}

//! Removing a job saves its 10-minute metrics as the partition's history; a job without them
//! leaves the history untouched, and a pipeline stop saves nothing.
TEST_F(TJobBalancerTest, JobRemovalSavesMetricsHistory)
{
    Reset();
    PrepareBalancerTest(2, {{5, {}}});
    DistributeJobs();

    auto partitionIds = GetPartitionIds();
    auto matureId = partitionIds[0];
    auto youngId = partitionIds[1];
    auto initializingId = partitionIds[2];
    auto stoppedId = partitionIds[3];
    // Steady for five minutes: the rate exists but the windows still hold the initialization.
    auto immatureId = partitionIds[4];
    auto matureWorker = GetJob(matureId)->WorkerAddress;
    SetJobStatus(immatureId, 8 * BaseCpuLoad, TInstant::Now() - TDuration::Hours(1), TInstant::Now() - TDuration::Minutes(15));
    SetJobStatus(matureId, 7 * BaseCpuLoad)->mutable_performance_metrics()->set_messages_per_second_10m(42);
    SetJobStatus(youngId, std::nullopt, TInstant::Now());
    SetJobStatus(initializingId, 9 * BaseCpuLoad)->mutable_performance_metrics()->set_metrics_steady_pending(true);
    SetJobStatus(stoppedId, 5 * BaseCpuLoad);

    FlowView->State->StartMutation();
    for (const auto& partitionId : {matureId, youngId, initializingId, immatureId}) {
        NBalancer::RemoveJobKeepingMetrics(FlowView, GetJob(partitionId)->JobId, EJobFinishReason::Rebalanced);
    }
    NBalancer::RemoveJobKeepingMetrics(FlowView, GetJob(stoppedId)->JobId, EJobFinishReason::Stopped);
    FlowView->State->CommitMutation();

    auto history = GetMetricsHistory(matureId);
    ASSERT_TRUE(history);
    EXPECT_EQ(history->WorkerAddress, matureWorker);
    EXPECT_DOUBLE_EQ(history->CpuUsage, 7 * BaseCpuLoad);
    EXPECT_DOUBLE_EQ(*history->MessagesPerSecond, 42);
    EXPECT_FALSE(GetMetricsHistory(youngId));
    EXPECT_FALSE(GetMetricsHistory(initializingId));
    EXPECT_FALSE(GetMetricsHistory(immatureId));
    EXPECT_FALSE(GetMetricsHistory(stoppedId));
}

//! The histories share one persisted document of limited size: past the limit only a partition
//! heavier than the lightest remembered one gets in, replacing it.
TEST_F(TJobBalancerTest, PartitionHistoryLimitKeepsTheHeaviest)
{
    Reset();
    PrepareBalancerTest(2, {{4, {}}});
    DistributeJobs();
    FlowView->CurrentDynamicSpec->GetValue()->JobManager->PartitionHistoryLimit = 2;

    auto partitionIds = GetPartitionIds();
    std::vector<double> loads = {1.0, 3.0, 2.0, 5.0};
    std::vector<TJobId> jobIds;
    for (int index = 0; index < 4; ++index) {
        SetJobStatus(partitionIds[index], loads[index] * BaseCpuLoad);
        jobIds.push_back(GetJob(partitionIds[index])->JobId);
    }

    FlowView->State->StartMutation();
    for (int index = 0; index < 3; ++index) {
        NBalancer::RemoveJobKeepingMetrics(FlowView, jobIds[index], EJobFinishReason::LostWorker);
    }
    // 3.0 and 2.0 fit; 1.0 is the lightest of the three and 2.0 evicted it.
    EXPECT_FALSE(GetMetricsHistory(partitionIds[0]));
    EXPECT_TRUE(GetMetricsHistory(partitionIds[1]));
    EXPECT_TRUE(GetMetricsHistory(partitionIds[2]));

    NBalancer::RemoveJobKeepingMetrics(FlowView, jobIds[3], EJobFinishReason::LostWorker);
    FlowView->State->CommitMutation();
    EXPECT_FALSE(GetMetricsHistory(partitionIds[2]));
    EXPECT_TRUE(GetMetricsHistory(partitionIds[1]));
    EXPECT_TRUE(GetMetricsHistory(partitionIds[3]));
    EXPECT_EQ(FlowView->State->BalancerState->PartitionHistories.size(), 2u);
}

//! A history outlives its usefulness once the partition's next job has matured on the same
//! worker, or the partition is gone; a moved partition keeps it for the coefficient observation.
TEST_F(TJobBalancerTest, MaturedJobDropsMetricsHistory)
{
    Reset();
    PrepareBalancerTest(2, {{4, {}}});
    DistributeJobs();
    SetMatureStatusesWithRates(BaseCpuLoad, 100.0, TVersion(3));

    auto partitionIds = GetPartitionIds();
    auto stayedId = partitionIds[0];
    auto movedId = partitionIds[1];
    auto goneId = TPartitionId(TGuid::Create());
    auto stayedWorker = GetJob(stayedId)->WorkerAddress;
    auto otherWorker = stayedWorker == GetWorkerAddress(0) ? GetWorkerAddress(1) : GetWorkerAddress(0);
    SetMetricsHistory(stayedId, stayedWorker, 2 * BaseCpuLoad, 100.0, TVersion(3));
    // A different implementation: no observation to take, maturity alone retires the entry.
    SetMetricsHistory(movedId, otherWorker, 2 * BaseCpuLoad, 100.0, TVersion(2));
    SetMetricsHistory(goneId, otherWorker, 2 * BaseCpuLoad, 100.0, TVersion(3));

    DistributeJobs();
    EXPECT_FALSE(GetMetricsHistory(stayedId));
    EXPECT_FALSE(GetMetricsHistory(movedId));
    EXPECT_FALSE(GetMetricsHistory(goneId));
    EXPECT_TRUE(FlowView->State->BalancerState->PartitionHistories.empty());
}

//! A worker over its count limit is not relieved while the partition the kick would pick is still
//! warming up, and no other partition is kicked in its place; mature metrics unblock the kick.
//! One idle worker of six is below the idle share that lifts the protection.
TEST_F(TJobBalancerTest, WarmupProtectionSkipsKickOfYoungPartitions)
{
    Reset();
    PrepareBalancerTest(5, {{50, {}}});
    DistributeJobs();
    auto worker = New<NFlow::TWorker>();
    worker->RpcAddress = GetWorkerAddress(5);
    FlowView->State->Workers[worker->RpcAddress] = worker;

    // Five minutes into their warm-up the jobs have invested too much to be moved.
    for (const auto& partitionId : GetPartitionIds()) {
        SetJobStatus(partitionId, /*cpuUsage10m*/ std::nullopt, /*startTime*/ TInstant::Now() - TDuration::Minutes(5));
    }
    DistributeJobs();
    EXPECT_EQ(GetJobCountOnWorker()[GetWorkerAddress(5)], 0);

    for (const auto& partitionId : GetPartitionIds()) {
        SetJobStatus(partitionId, BaseCpuLoad);
    }
    DistributeJobs();
    EXPECT_GT(GetJobCountOnWorker()[GetWorkerAddress(5)], 0);
}

//! When too many workers of the group are idle (here one of three), warm-up protection is lifted
//! and immature jobs are kicked towards them; a lower idle share keeps the protection.
TEST_F(TJobBalancerTest, WarmupProtectionLiftedWhileManyWorkersIdle)
{
    Reset();
    PrepareBalancerTest(2, {{20, {}}});
    DistributeJobs();
    auto worker = New<NFlow::TWorker>();
    worker->RpcAddress = GetWorkerAddress(2);
    FlowView->State->Workers[worker->RpcAddress] = worker;
    for (const auto& partitionId : GetPartitionIds()) {
        SetJobStatus(partitionId, /*cpuUsage10m*/ std::nullopt, /*startTime*/ TInstant::Now() - TDuration::Minutes(5));
    }
    EXPECT_FALSE(NBalancer::IsWarmupProtectionActive(FlowView, FlowView->CurrentDynamicSpec->GetValue()->JobManager, TWorkerGroupId()));

    FlowView->CurrentDynamicSpec->GetValue()->JobManager->BalanceWarmupIdleWorkerShare = 0.5;
    EXPECT_TRUE(NBalancer::IsWarmupProtectionActive(FlowView, FlowView->CurrentDynamicSpec->GetValue()->JobManager, TWorkerGroupId()));
    DistributeJobs();
    EXPECT_EQ(GetJobCountOnWorker()[GetWorkerAddress(2)], 0);

    FlowView->CurrentDynamicSpec->GetValue()->JobManager->BalanceWarmupIdleWorkerShare = 0.2;
    DistributeJobs();
    EXPECT_GT(GetJobCountOnWorker()[GetWorkerAddress(2)], 0);
}

//! A worker that registers seconds after the pipeline start must still receive its share: the
//! jobs placed meanwhile are seconds old and have nothing to protect.
TEST_F(TJobBalancerTest, WarmupProtectionSpreadsFreshlyStartedJobsToLateWorkers)
{
    Reset();
    PrepareBalancerTest(1, {{10, {}}});
    DistributeJobs();
    auto worker = New<NFlow::TWorker>();
    worker->RpcAddress = GetWorkerAddress(1);
    FlowView->State->Workers[worker->RpcAddress] = worker;

    for (const auto& partitionId : GetPartitionIds()) {
        SetJobStatus(partitionId, /*cpuUsage10m*/ std::nullopt, /*startTime*/ TInstant::Now() - TDuration::Seconds(20));
    }
    DistributeJobs();
    EXPECT_GT(GetJobCountOnWorker()[GetWorkerAddress(1)], 0);
}

TEST_F(TJobBalancerTest, WarmupProtectionOffKicksYoungPartitions)
{
    Reset();
    PrepareBalancerTest(1, {{10, {}}});
    FlowView->CurrentDynamicSpec->GetValue()->JobManager->BalanceWarmupProtection = false;
    DistributeJobs();
    auto worker = New<NFlow::TWorker>();
    worker->RpcAddress = GetWorkerAddress(1);
    FlowView->State->Workers[worker->RpcAddress] = worker;

    for (const auto& partitionId : GetPartitionIds()) {
        SetJobStatus(partitionId, /*cpuUsage10m*/ std::nullopt, /*startTime*/ TInstant::Now());
    }
    DistributeJobs();
    EXPECT_GT(GetJobCountOnWorker()[GetWorkerAddress(1)], 0);
}

//! Maturity: the 10-minute rate exists and one more window has passed since it appeared.
TEST_F(TJobBalancerTest, PartitionIsMovableOnceMetricsMature)
{
    Reset();
    PrepareBalancerTest(2, {{4, {}}});
    const auto& spec = FlowView->CurrentDynamicSpec->GetValue()->JobManager;
    auto partitionId = GetPartitionIds()[0];
    auto movable = [&] {
        return NBalancer::IsPartitionMovable(FlowView, partitionId, NBalancer::IsWarmupProtectionActive(FlowView, spec, TWorkerGroupId()));
    };
    EXPECT_TRUE(movable());

    DistributeJobs();
    EXPECT_FALSE(movable());
    SetJobStatus(partitionId, std::nullopt);
    EXPECT_FALSE(movable());
    // Seconds after the start nothing has been invested yet.
    SetJobStatus(partitionId, std::nullopt, TInstant::Now() - TDuration::Seconds(30));
    EXPECT_TRUE(movable());
    SetJobStatus(partitionId, std::nullopt, TInstant::Now() - TDuration::Minutes(3));
    EXPECT_FALSE(movable());
    SetJobStatus(partitionId, BaseCpuLoad, TInstant::Now() - TDuration::Hours(1), TInstant::Now() - TDuration::Minutes(15));
    EXPECT_FALSE(movable());
    SetJobStatus(partitionId, BaseCpuLoad, TInstant::Now() - TDuration::Hours(1), TInstant::Now() - TDuration::Minutes(25));
    EXPECT_TRUE(movable());
    SetJobStatus(partitionId, BaseCpuLoad);
    EXPECT_TRUE(movable());
    // A first iteration longer than the windows: the rate exists but describes initialization.
    SetJobStatus(partitionId, BaseCpuLoad)->mutable_performance_metrics()->set_metrics_steady_pending(true);
    EXPECT_FALSE(movable());

    SetJobStatus(partitionId, std::nullopt);
    spec->BalanceWarmupProtection = false;
    EXPECT_TRUE(movable());
}

//! A partition that moved and matured on its new worker yields one observation for the worker
//! pair, exactly once, and the solved coefficients make the cheaper worker faster.
TEST_F(TJobBalancerTest, ProbingLearnsFromMovedPartition)
{
    Reset();
    PrepareBalancerTest(2, {{4, {}}});
    DistributeJobs();
    const TVersion specVersion(3);
    SetMatureStatusesWithRates(BaseCpuLoad, 100.0, specVersion);

    std::optional<TPartitionId> movedId;
    for (const auto& partitionId : GetPartitionIds()) {
        if (GetJob(partitionId)->WorkerAddress == GetWorkerAddress(1)) {
            movedId = partitionId;
            break;
        }
    }
    ASSERT_TRUE(movedId);
    // On worker 0 the partition burned twice the CPU per message it burns on worker 1 now.
    SetMetricsHistory(*movedId, GetWorkerAddress(0), 2 * BaseCpuLoad, 100.0, specVersion);

    DistributeJobs();
    const auto& state = GetBalancerGroupState();
    ASSERT_EQ(state->WorkerCoefEdges.size(), 1u);
    const auto& edge = state->WorkerCoefEdges.at(GetWorkerAddress(0)).at(GetWorkerAddress(1));
    EXPECT_EQ(edge.From, GetWorkerAddress(0));
    EXPECT_EQ(edge.To, GetWorkerAddress(1));
    EXPECT_NEAR(edge.Obs, -std::log(2.0), 1e-9);
    EXPECT_DOUBLE_EQ(edge.Weight, 0.5);
    double difference = state->WorkerLogCoefs.at(GetWorkerAddress(1)) - state->WorkerLogCoefs.at(GetWorkerAddress(0));
    EXPECT_NEAR(difference, -std::log(2.0) * 0.5 / 0.525, 1e-3);
    // Taken into account exactly once: the history is dropped with the observation.
    EXPECT_FALSE(GetMetricsHistory(*movedId));

    DistributeJobs();
    ASSERT_EQ(GetBalancerGroupState()->WorkerCoefEdges.size(), 1u);
    EXPECT_DOUBLE_EQ(GetBalancerGroupState()->WorkerCoefEdges.at(GetWorkerAddress(0)).at(GetWorkerAddress(1)).Weight, 0.5);

    // The state survives the round trip through YSON that persists it.
    auto restored = ConvertTo<TBalancerStatePtr>(NYson::ConvertToYsonString(FlowView->State->BalancerState));
    const auto& restoredEdges = restored->Groups.at(TWorkerGroupId())->WorkerCoefEdges;
    ASSERT_EQ(restoredEdges.size(), 1u);
    EXPECT_DOUBLE_EQ(restoredEdges.at(GetWorkerAddress(0)).at(GetWorkerAddress(1)).Obs, edge.Obs);
}

//! A graceful move creates the new job in the iteration whose feedback still holds the status of
//! the job it replaced: that status is the history itself and must not be compared with it.
TEST_F(TJobBalancerTest, ProbingWaitsForTheStatusOfTheNewJob)
{
    Reset();
    PrepareBalancerTest(2, {{4, {}}});
    DistributeJobs();
    const TVersion specVersion(3);
    SetMatureStatusesWithRates(BaseCpuLoad, 100.0, specVersion);

    // Swap one partition of each worker, so that the layout stays even and nothing else moves.
    std::optional<TPartitionId> movedId;
    std::optional<TPartitionId> swappedId;
    for (const auto& partitionId : GetPartitionIds()) {
        auto& slot = GetJob(partitionId)->WorkerAddress == GetWorkerAddress(0) ? movedId : swappedId;
        if (!slot) {
            slot = partitionId;
        }
    }
    ASSERT_TRUE(movedId && swappedId);
    {
        FlowView->State->StartMutation();
        for (const auto& [partitionId, toWorker] : {std::pair(*movedId, GetWorkerAddress(1)), std::pair(*swappedId, GetWorkerAddress(0))}) {
            NBalancer::RemoveJobKeepingMetrics(FlowView, GetJob(partitionId)->JobId, EJobFinishReason::Rebalanced);
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->WorkerAddress = toWorker;
            job->WorkerIncarnationId = FlowView->State->Workers.at(toWorker)->IncarnationId;
            job->PartitionId = partitionId;
            FlowView->State->ExecutionSpec->Layout->CreateJob(job);
        }
        FlowView->State->CommitMutation();
    }
    // Only the first partition is to give an observation.
    SetMetricsHistory(*swappedId, GetWorkerAddress(1), BaseCpuLoad, 100.0, TVersion(2));
    ASSERT_TRUE(GetMetricsHistory(*movedId));

    DistributeJobs();
    EXPECT_TRUE(GetBalancerGroupState()->WorkerCoefEdges.empty());
    EXPECT_TRUE(GetMetricsHistory(*movedId));
    EXPECT_TRUE(GetMetricsHistory(*swappedId));

    // The next feedback collection drops the previous jobs' statuses; the new jobs have none yet.
    FlowView->Feedback->PartitionJobStatuses.erase(*movedId);
    FlowView->Feedback->PartitionJobStatuses.erase(*swappedId);
    DistributeJobs();
    EXPECT_TRUE(GetBalancerGroupState()->WorkerCoefEdges.empty());
    EXPECT_TRUE(GetMetricsHistory(*movedId));
    EXPECT_TRUE(GetMetricsHistory(*swappedId));

    // The new jobs report their own metrics: twice the CPU per message.
    SetMatureStatusesWithRates(2 * BaseCpuLoad, 100.0, specVersion);
    DistributeJobs();
    const auto& state = GetBalancerGroupState();
    ASSERT_EQ(state->WorkerCoefEdges.size(), 1u);
    const auto& edge = state->WorkerCoefEdges.at(GetWorkerAddress(0)).at(GetWorkerAddress(1));
    EXPECT_NEAR(edge.Obs, std::log(2.0), 1e-9);
    EXPECT_DOUBLE_EQ(edge.Weight, 0.5);
    EXPECT_FALSE(GetMetricsHistory(*movedId));
    EXPECT_FALSE(GetMetricsHistory(*swappedId));
}

//! In the legacy coefficient mode the history is retired once the new job matures, not in the
//! iteration of the move, where the feedback still shows the previous job as mature.
TEST_F(TJobBalancerTest, LegacyModeKeepsHistoryUntilTheNewJobMatures)
{
    Reset();
    PrepareBalancerTest(2, {{4, {}}});
    FlowView->CurrentDynamicSpec->GetValue()->JobManager->WorkerCoefMode = EWorkerCoefMode::Legacy;
    DistributeJobs();
    SetMatureStatusesWithRates(BaseCpuLoad, 100.0, TVersion(3));

    auto movedId = GetPartitionIds()[0];
    auto fromWorker = GetJob(movedId)->WorkerAddress;
    auto toWorker = fromWorker == GetWorkerAddress(0) ? GetWorkerAddress(1) : GetWorkerAddress(0);
    {
        FlowView->State->StartMutation();
        NBalancer::RemoveJobKeepingMetrics(FlowView, GetJob(movedId)->JobId, EJobFinishReason::Rebalanced);
        auto job = New<TJob>();
        job->JobId = TJobId(TGuid::Create());
        job->WorkerAddress = toWorker;
        job->WorkerIncarnationId = FlowView->State->Workers.at(toWorker)->IncarnationId;
        job->PartitionId = movedId;
        FlowView->State->ExecutionSpec->Layout->CreateJob(job);
        FlowView->State->CommitMutation();
    }
    ASSERT_TRUE(GetMetricsHistory(movedId));

    DistributeJobs();
    EXPECT_TRUE(GetMetricsHistory(movedId));

    SetMatureStatusesWithRates(BaseCpuLoad, 100.0, TVersion(3));
    DistributeJobs();
    EXPECT_FALSE(GetMetricsHistory(movedId));
}

//! A job removed before the feedback has reported it leaves the history of its predecessor alone.
TEST_F(TJobBalancerTest, JobRemovalIgnoresStatusOfPreviousJob)
{
    Reset();
    PrepareBalancerTest(2, {{2, {}}});
    DistributeJobs();
    SetMatureStatusesWithRates(BaseCpuLoad, 100.0, TVersion(3));

    auto partitionId = GetPartitionIds()[0];
    auto firstWorker = GetJob(partitionId)->WorkerAddress;
    auto otherWorker = firstWorker == GetWorkerAddress(0) ? GetWorkerAddress(1) : GetWorkerAddress(0);
    FlowView->State->StartMutation();
    NBalancer::RemoveJobKeepingMetrics(FlowView, GetJob(partitionId)->JobId, EJobFinishReason::Rebalanced);
    auto job = New<TJob>();
    job->JobId = TJobId(TGuid::Create());
    job->WorkerAddress = otherWorker;
    job->WorkerIncarnationId = FlowView->State->Workers.at(otherWorker)->IncarnationId;
    job->PartitionId = partitionId;
    FlowView->State->ExecutionSpec->Layout->CreateJob(job);
    NBalancer::RemoveJobKeepingMetrics(FlowView, job->JobId, EJobFinishReason::Rebalanced);
    FlowView->State->CommitMutation();

    auto history = GetMetricsHistory(partitionId);
    ASSERT_TRUE(history);
    EXPECT_EQ(history->WorkerAddress, firstWorker);
}

//! A move across a pipeline spec change compares different implementations: no observation,
//! but the history is retired all the same.
TEST_F(TJobBalancerTest, ProbingSkipsObservationAcrossImplementations)
{
    Reset();
    PrepareBalancerTest(2, {{4, {}}});
    DistributeJobs();
    SetMatureStatusesWithRates(BaseCpuLoad, 100.0, TVersion(3));
    auto movedId = GetPartitionIds()[0];
    auto otherWorker = GetJob(movedId)->WorkerAddress == GetWorkerAddress(0) ? GetWorkerAddress(1) : GetWorkerAddress(0);
    SetMetricsHistory(movedId, otherWorker, 2 * BaseCpuLoad, 100.0, TVersion(2));

    DistributeJobs();
    EXPECT_TRUE(GetBalancerGroupState()->WorkerCoefEdges.empty());
    EXPECT_FALSE(GetMetricsHistory(movedId));
}

//! Each worker group keeps its own observations, even for a worker that is in both.
TEST_F(TJobBalancerTest, ProbingStateIsPerWorkerGroup)
{
    Reset();
    std::vector<TWorkerGroupDescription> workerGroupDescriptions;
    workerGroupDescriptions.push_back(TWorkerGroupDescription{2, {GetWorkerGroupId(0), GetWorkerGroupId(1)}});
    std::vector<TComputationDescription> computationDescriptions;
    computationDescriptions.push_back(TComputationDescription{4, {}, GetWorkerGroupId(0)});
    computationDescriptions.push_back(TComputationDescription{4, {}, GetWorkerGroupId(1)});
    PrepareBalancerTest(workerGroupDescriptions, computationDescriptions);
    DistributeJobs();
    SetMatureStatusesWithRates(BaseCpuLoad, 100.0, TVersion(3));

    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    for (const auto& partitionId : GetPartitionIds()) {
        if (layout->Partitions.at(partitionId)->ComputationId != GetComputationId(0)) {
            continue;
        }
        auto otherWorker = GetJob(partitionId)->WorkerAddress == GetWorkerAddress(0) ? GetWorkerAddress(1) : GetWorkerAddress(0);
        SetMetricsHistory(partitionId, otherWorker, 2 * BaseCpuLoad, 100.0, TVersion(3));
        break;
    }

    DistributeJobs();
    EXPECT_EQ(GetBalancerGroupState(GetWorkerGroupId(0))->WorkerCoefEdges.size(), 1u);
    EXPECT_TRUE(GetBalancerGroupState(GetWorkerGroupId(1))->WorkerCoefEdges.empty());
}

//! A persisted state with a non-finite value is dropped whatever the coefficient mode, so that it
//! does not outlive the mode that wrote it.
TEST_F(TJobBalancerTest, PoisonedWorkerCoefStateIsDroppedInLegacyMode)
{
    Reset();
    PrepareBalancerTest(2, {{4, {}}});
    FlowView->CurrentDynamicSpec->GetValue()->JobManager->WorkerCoefMode = EWorkerCoefMode::Legacy;
    auto state = New<TBalancerGroupState>();
    auto& edge = state->WorkerCoefEdges[GetWorkerAddress(0)][GetWorkerAddress(1)];
    edge.From = GetWorkerAddress(0);
    edge.To = GetWorkerAddress(1);
    edge.Obs = std::nan("");
    edge.Weight = 1.0;
    edge.UpdatedAt = TInstant::Now();
    state->WorkerLogCoefs[GetWorkerAddress(0)] = std::nan("");
    // As the controller reads it back from the persisted document.
    FlowView->State->BalancerState->Groups[TWorkerGroupId()] = ConvertTo<TBalancerGroupStatePtr>(NYson::ConvertToYsonString(state));
    ASSERT_TRUE(std::isnan(GetBalancerGroupState()->WorkerLogCoefs.at(GetWorkerAddress(0))));

    DistributeJobs();
    ASSERT_TRUE(FlowView->State->BalancerState->Groups.contains(TWorkerGroupId()));
    EXPECT_TRUE(GetBalancerGroupState()->WorkerCoefEdges.empty());
    EXPECT_TRUE(GetBalancerGroupState()->WorkerLogCoefs.empty());
}

//! The first observation after a poisoned state is not lost with it, whichever part was poisoned.
TEST_F(TJobBalancerTest, ProbingKeepsTheFirstObservationAfterPoisonedState)
{
    Reset();
    PrepareBalancerTest(2, {{4, {}}});
    DistributeJobs();
    const TVersion specVersion(3);
    SetMatureStatusesWithRates(BaseCpuLoad, 100.0, specVersion);
    auto& edge = GetBalancerGroupState()->WorkerCoefEdges[GetWorkerAddress(1)]["gone"];
    edge.From = GetWorkerAddress(1);
    edge.To = "gone";
    edge.Obs = std::nan("");
    edge.Weight = 1.0;
    edge.UpdatedAt = TInstant::Now();
    GetBalancerGroupState()->WorkerLogCoefs[GetWorkerAddress(0)] = std::nan("");

    std::optional<TPartitionId> movedId;
    for (const auto& partitionId : GetPartitionIds()) {
        if (GetJob(partitionId)->WorkerAddress == GetWorkerAddress(1)) {
            movedId = partitionId;
            break;
        }
    }
    ASSERT_TRUE(movedId);
    SetMetricsHistory(*movedId, GetWorkerAddress(0), 2 * BaseCpuLoad, 100.0, specVersion);

    DistributeJobs();
    const auto& state = GetBalancerGroupState();
    ASSERT_EQ(state->WorkerCoefEdges.size(), 1u);
    const auto& observed = state->WorkerCoefEdges.at(GetWorkerAddress(0)).at(GetWorkerAddress(1));
    EXPECT_NEAR(observed.Obs, -std::log(2.0), 1e-9);
    EXPECT_DOUBLE_EQ(observed.Weight, 0.5);
    EXPECT_EQ(state->WorkerLogCoefs.size(), 2u);
    for (const auto& [worker, logCoef] : state->WorkerLogCoefs) {
        EXPECT_TRUE(std::isfinite(logCoef)) << worker;
    }
}

//! A group that lost its last computation has no balancer to age its observations, so its
//! persisted state is dropped outright; the groups still in the spec keep theirs.
TEST_F(TJobBalancerTest, RemovedWorkerGroupStateIsDropped)
{
    Reset();
    PrepareBalancerTest(2, {{4, {}}});
    DistributeJobs();
    SetMatureStatusesWithRates(BaseCpuLoad, 100.0, TVersion(3));
    auto movedId = GetPartitionIds()[0];
    auto otherWorker = GetJob(movedId)->WorkerAddress == GetWorkerAddress(0) ? GetWorkerAddress(1) : GetWorkerAddress(0);
    SetMetricsHistory(movedId, otherWorker, 2 * BaseCpuLoad, 100.0, TVersion(3));
    DistributeJobs();
    ASSERT_EQ(GetBalancerGroupState()->WorkerCoefEdges.size(), 1u);

    const TWorkerGroupId removedGroup("removed");
    auto& groups = FlowView->State->BalancerState->Groups;
    groups[removedGroup] = ConvertTo<TBalancerGroupStatePtr>(NYson::ConvertToYsonString(GetBalancerGroupState()));
    ASSERT_EQ(groups.size(), 2u);

    DistributeJobs();
    EXPECT_FALSE(groups.contains(removedGroup));
    EXPECT_EQ(GetBalancerGroupState()->WorkerCoefEdges.size(), 1u);
}

TEST_F(TJobBalancerTest, WorkerGroupBasics)
{
    auto runTest = [&] (const std::vector<int>& workerCounts, const std::vector<std::vector<int>>& partitionCounts, bool cpuAwareBalancer) {
        YT_ASSERT(std::ssize(workerCounts) == std::ssize(partitionCounts));
        Reset();
        std::vector<TWorkerGroupDescription> workerGroupDescriptions;
        std::vector<TComputationDescription> computationDescriptions;
        for (int i = 0; i < std::ssize(workerCounts); ++i) {
            TWorkerGroupId group = GetWorkerGroupId(i);
            workerGroupDescriptions.push_back(TWorkerGroupDescription{workerCounts[i], {group}});
            for (int partitionCount : partitionCounts[i]) {
                computationDescriptions.push_back(TComputationDescription{partitionCount, {}, group});
            }
        }
        PrepareBalancerTest(workerGroupDescriptions, computationDescriptions, 1, TDuration::MilliSeconds(50), cpuAwareBalancer);
        SetCpuLoadUniform();
        DistributeJobs();
        THashMap<TWorkerGroupId, THashMap<TComputationId, THashMap<std::string, int>>> jobCounts;
        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            const auto& computationId = partition->ComputationId;
            const auto& computationDescription = ComputationDescriptions.at(computationId);
            EXPECT_TRUE(partition->CurrentJobId);
            if (!partition->CurrentJobId) {
                continue;
            }
            const auto& job = FlowView->State->ExecutionSpec->Layout->Jobs.at(*partition->CurrentJobId);
            const auto& workerAddress = job->WorkerAddress;
            const auto& worker = FlowView->State->Workers.at(workerAddress);
            EXPECT_EQ(computationDescription.WorkerGroup, worker->Groups[0]);
            jobCounts[computationDescription.WorkerGroup][computationId][workerAddress]++;
        }
        for (const auto& [workerGroup, computationCounts] : jobCounts) {
            EXPECT_EQ(std::ssize(computationCounts), ComputationCountByGroup.at(workerGroup));
            for (const auto& [computationId, workerCounts] : computationCounts) {
                EXPECT_EQ(std::ssize(workerCounts), WorkerCountByGroup.at(workerGroup));
                auto jobCounts = MapValues(workerCounts);
                ASSERT_LE(std::ranges::max(jobCounts), std::ranges::min(jobCounts) + 1) << Format("Computation %v is not distributed equally", computationId);
            }
        }
        DistributeJobs();
        ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->GetUpdated(), 0);
    };

    for (bool cpuAwareBalancer : {true, false}) {
        runTest({1}, {{12}}, cpuAwareBalancer);
        runTest({3}, {{12, 9, 6}}, cpuAwareBalancer);
        runTest({1, 1}, {{12}, {12}}, cpuAwareBalancer);
        runTest({3, 3}, {{12}, {12}}, cpuAwareBalancer);
        runTest({3, 3, 1}, {{12}, {12}, {3}}, cpuAwareBalancer);
        runTest({3, 3, 1}, {{12, 6}, {12, 9}, {3}}, cpuAwareBalancer);
    }
}

TEST_F(TJobBalancerTest, WorkerGroupBrokenGroup)
{
    auto runTest = [&] (const std::vector<int>& workerCounts, const std::vector<std::vector<int>>& partitionCounts, bool cpuAwareBalancer) {
        YT_ASSERT(std::ssize(workerCounts) == std::ssize(partitionCounts));
        Reset();
        std::vector<TWorkerGroupDescription> workerGroupDescriptions;
        std::vector<TComputationDescription> computationDescriptions;
        for (int i = 0; i < std::ssize(workerCounts); ++i) {
            TWorkerGroupId group = GetWorkerGroupId(i);
            TWorkerGroupId wrongGroup = TWorkerGroupId(Format("wrong group %v", i));
            workerGroupDescriptions.push_back(TWorkerGroupDescription{workerCounts[i], {group}});
            for (int partitionCount : partitionCounts[i]) {
                if (i % 2 == 0) {
                    computationDescriptions.push_back(TComputationDescription{partitionCount, {}, wrongGroup, i % 2});
                } else {
                    computationDescriptions.push_back(TComputationDescription{partitionCount, {}, group, i % 2});
                }
            }
        }
        PrepareBalancerTest(workerGroupDescriptions, computationDescriptions, 1, TDuration::MilliSeconds(50), cpuAwareBalancer);
        // The even-indexed computations target a deliberately empty "wrong group". Exempt it from the
        // per-group minimum-worker check (set the minimum to 0) so the pipeline is not paused; those
        // computations simply get no jobs.
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        for (int i = 0; i < std::ssize(workerCounts); ++i) {
            if (i % 2 == 0) {
                auto groupOverride = New<TDynamicJobManagerSpec>();
                groupOverride->MinimumWorkerCount = 0;
                dynamicSpec->JobManager->WorkerGroupOverride[TWorkerGroupId(Format("wrong group %v", i))] = groupOverride;
            }
        }
        SetCpuLoadUniform();
        FlowView->State->StartMutation();
        JobManager->DistributeJobs(FlowView);
        FlowView->State->CommitMutation();
        THashMap<TWorkerGroupId, THashMap<TComputationId, THashMap<std::string, int>>> jobCounts;
        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            const auto& computationId = partition->ComputationId;
            const auto& computationDescription = ComputationDescriptions.at(computationId);
            if (computationDescription.Tag == 0) {
                EXPECT_TRUE(!partition->CurrentJobId);
            } else {
                EXPECT_TRUE(partition->CurrentJobId);
            }
            if (!partition->CurrentJobId) {
                continue;
            }
            const auto& job = FlowView->State->ExecutionSpec->Layout->Jobs.at(*partition->CurrentJobId);
            const auto& workerAddress = job->WorkerAddress;
            const auto& worker = FlowView->State->Workers.at(workerAddress);
            EXPECT_EQ(computationDescription.WorkerGroup, worker->Groups[0]);
            jobCounts[computationDescription.WorkerGroup][computationId][workerAddress]++;
        }
        for (const auto& [workerGroup, computationCounts] : jobCounts) {
            EXPECT_EQ(std::ssize(computationCounts), ComputationCountByGroup.at(workerGroup));
            for (const auto& [computationId, workerCounts] : computationCounts) {
                EXPECT_EQ(std::ssize(workerCounts), WorkerCountByGroup.at(workerGroup));
                auto jobCounts = MapValues(workerCounts);
                ASSERT_LE(std::ranges::max(jobCounts), std::ranges::min(jobCounts) + 1) << Format("Computation %v is not distributed equally", computationId);
            }
        }
    };

    for (bool cpuAwareBalancer : {true, false}) {
        runTest({1}, {{12}}, cpuAwareBalancer);
        runTest({3}, {{12, 9, 6}}, cpuAwareBalancer);
        runTest({1, 1}, {{12}, {12}}, cpuAwareBalancer);
        runTest({3, 3}, {{12}, {12}}, cpuAwareBalancer);
        runTest({3, 3, 1}, {{12}, {12}, {3}}, cpuAwareBalancer);
        runTest({3, 3, 1}, {{12, 6}, {12, 9}, {3}}, cpuAwareBalancer);
    }
}

TEST_F(TJobBalancerTest, WorkerGroupMultipleGroupsInWorker)
{
    auto runTest = [&] (const std::vector<int>& workerCounts, const std::vector<std::vector<int>>& partitionCounts, bool cpuAwareBalancer) {
        YT_ASSERT(std::ssize(workerCounts) == std::ssize(partitionCounts));
        Reset();
        std::vector<TWorkerGroupDescription> workerGroupDescriptions;
        std::vector<TComputationDescription> computationDescriptions;
        std::vector<TWorkerGroupId> groups;
        for (int i = 0; i < std::ssize(workerCounts); ++i) {
            TWorkerGroupId group = GetWorkerGroupId(i);
            groups.push_back(group);
            workerGroupDescriptions.push_back(TWorkerGroupDescription{workerCounts[i], groups});
            for (int partitionCount : partitionCounts[i]) {
                computationDescriptions.push_back(TComputationDescription{partitionCount, {}, group});
            }
        }
        PrepareBalancerTest(workerGroupDescriptions, computationDescriptions, 1, TDuration::MilliSeconds(50), cpuAwareBalancer);
        SetCpuLoadUniform();
        DistributeJobs();
        THashMap<TWorkerGroupId, THashMap<TComputationId, THashMap<std::string, int>>> jobCounts;
        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            const auto& computationId = partition->ComputationId;
            const auto& computationDescription = ComputationDescriptions.at(computationId);
            EXPECT_TRUE(partition->CurrentJobId);
            if (!partition->CurrentJobId) {
                continue;
            }
            const auto& job = FlowView->State->ExecutionSpec->Layout->Jobs.at(*partition->CurrentJobId);
            const auto& workerAddress = job->WorkerAddress;
            const auto& worker = FlowView->State->Workers.at(workerAddress);
            bool workerHasGroup = false;
            for (const auto& group : worker->Groups) {
                workerHasGroup = workerHasGroup || computationDescription.WorkerGroup == group;
            }
            EXPECT_TRUE(workerHasGroup);
            jobCounts[computationDescription.WorkerGroup][computationId][workerAddress]++;
        }
        for (const auto& [workerGroup, computationCounts] : jobCounts) {
            EXPECT_EQ(std::ssize(computationCounts), ComputationCountByGroup.at(workerGroup));
            for (const auto& [computationId, workerCounts] : computationCounts) {
                EXPECT_EQ(std::ssize(workerCounts), WorkerCountByGroup.at(workerGroup));
                auto jobCounts = MapValues(workerCounts);
                ASSERT_LE(std::ranges::max(jobCounts), std::ranges::min(jobCounts) + 1) << Format("Computation %v is not distributed equally", computationId);
            }
        }
        DistributeJobs();
        ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->GetUpdated(), 0);
    };

    for (bool cpuAwareBalancer : {true, false}) {
        runTest({1, 1}, {{12}, {12}}, cpuAwareBalancer);
        runTest({3, 3}, {{12}, {12}}, cpuAwareBalancer);
        runTest({3, 3, 1}, {{12}, {12}, {3}}, cpuAwareBalancer);
        runTest({3, 3, 1}, {{12, 10}, {12, 9}, {7}}, cpuAwareBalancer);
    }
}

TEST_F(TJobBalancerTest, WorkerGroupDifferentSpec)
{
    Reset();
    constexpr int workCount = 5;
    constexpr int partCount = 27;
    std::vector<TWorkerGroupDescription> workerGroupDescriptions;
    workerGroupDescriptions.push_back(TWorkerGroupDescription{workCount, {GetWorkerGroupId(0), GetWorkerGroupId(1)}});
    std::vector<TComputationDescription> computationDescriptions;
    computationDescriptions.push_back(TComputationDescription{partCount, {}, GetWorkerGroupId(0)});
    computationDescriptions.push_back(TComputationDescription{partCount, {}, GetWorkerGroupId(1)});
    PrepareBalancerTest(workerGroupDescriptions, computationDescriptions, 1, TDuration::MilliSeconds(50), false);
    auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
    // The slow worker is recognized by the legacy formula from the current load.
    dynamicSpec->JobManager->WorkerCoefMode = EWorkerCoefMode::Legacy;
    auto override0 = ConvertTo<TDynamicJobManagerSpecPtr>(NYson::ConvertToYsonString(dynamicSpec->JobManager));
    override0->BalancerType = EJobBalancerType::Greedy;
    auto override1 = ConvertTo<TDynamicJobManagerSpecPtr>(NYson::ConvertToYsonString(dynamicSpec->JobManager));
    override1->BalancerType = EJobBalancerType::CpuAware;
    EmplaceOrCrash(dynamicSpec->JobManager->WorkerGroupOverride, GetWorkerGroupId(0), override0);
    EmplaceOrCrash(dynamicSpec->JobManager->WorkerGroupOverride, GetWorkerGroupId(1), override1);
    SetCpuLoadUniform();
    DistributeJobs();
    for (int iteration = 0; iteration < 5; ++iteration) {
        SetCpuLoadSlowWorker({GetWorkerAddress(0)}, 2);
        DistributeJobs();
    }
    THashMap<TWorkerGroupId, THashMap<TComputationId, THashMap<std::string, int>>> jobCounts;
    for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
        const auto& computationId = partition->ComputationId;
        const auto& computationDescription = ComputationDescriptions.at(computationId);
        EXPECT_TRUE(partition->CurrentJobId);
        if (!partition->CurrentJobId) {
            continue;
        }
        const auto& job = FlowView->State->ExecutionSpec->Layout->Jobs.at(*partition->CurrentJobId);
        const auto& workerAddress = job->WorkerAddress;
        const auto& worker = FlowView->State->Workers.at(workerAddress);
        bool workerHasGroup = false;
        for (const auto& group : worker->Groups) {
            workerHasGroup = workerHasGroup || computationDescription.WorkerGroup == group;
        }
        EXPECT_TRUE(workerHasGroup);
        jobCounts[computationDescription.WorkerGroup][computationId][workerAddress]++;
    }
    {
        // Not CPU aware.
        auto workerGroup = GetWorkerGroupId(0);
        auto computationId = GetComputationId(0);
        const auto& computationCounts = jobCounts.at(workerGroup);
        EXPECT_EQ(std::ssize(computationCounts), 1);
        EXPECT_EQ(computationCounts.count(computationId), 1u);
        const auto& workerCounts = computationCounts.at(computationId);
        EXPECT_EQ(std::ssize(workerCounts), workCount);
        auto jobCounts = MapValues(workerCounts);
        ASSERT_LE(std::ranges::max(jobCounts), std::ranges::min(jobCounts) + 1) << Format("Computation %v is not distributed equally", computationId);
    }
    {
        // CPU aware.
        auto workerGroup = GetWorkerGroupId(1);
        auto computationId = GetComputationId(1);
        auto& computationCounts = jobCounts.at(workerGroup);
        EXPECT_EQ(std::ssize(computationCounts), 1);
        EXPECT_EQ(computationCounts.count(computationId), 1u);
        auto& workerCounts = computationCounts.at(computationId);
        workerCounts[GetWorkerAddress(0)] *= 2;
        EXPECT_EQ(std::ssize(workerCounts), workCount);
        auto jobCounts = MapValues(workerCounts);
        ASSERT_LE(std::ranges::max(jobCounts), std::ranges::min(jobCounts) + 1) << Format("Computation %v is not distributed equally", computationId);
    }
}

TEST_F(TJobBalancerTest, WorkerGroupAsync)
{
    auto runTest = [&] (const std::vector<int>& workerCounts, const std::vector<std::vector<int>>& partitionCounts, bool cpuAwareBalancer) {
        YT_ASSERT(std::ssize(workerCounts) == std::ssize(partitionCounts));
        Reset();
        std::vector<TWorkerGroupDescription> workerGroupDescriptions;
        std::vector<TComputationDescription> computationDescriptions;
        for (int i = 0; i < std::ssize(workerCounts); ++i) {
            TWorkerGroupId group = GetWorkerGroupId(i);
            workerGroupDescriptions.push_back(TWorkerGroupDescription{workerCounts[i], {group}});
            for (int partitionCount : partitionCounts[i]) {
                computationDescriptions.push_back(TComputationDescription{partitionCount, {}, group});
            }
        }
        PrepareBalancerTest(workerGroupDescriptions, computationDescriptions, 1, TDuration::MilliSeconds(50), cpuAwareBalancer, cpuAwareBalancer);
        SetCpuLoadUniform();
        DistributeJobs();

        THashMap<TWorkerGroupId, THashMap<TComputationId, THashMap<std::string, int>>> jobCounts;
        for (const auto& [partitionId, partition] : FlowView->State->ExecutionSpec->Layout->Partitions) {
            const auto& computationId = partition->ComputationId;
            const auto& computationDescription = ComputationDescriptions.at(computationId);
            EXPECT_TRUE(partition->CurrentJobId);
            if (!partition->CurrentJobId) {
                continue;
            }
            const auto& job = FlowView->State->ExecutionSpec->Layout->Jobs.at(*partition->CurrentJobId);
            const auto& workerAddress = job->WorkerAddress;
            const auto& worker = FlowView->State->Workers.at(workerAddress);
            EXPECT_EQ(computationDescription.WorkerGroup, worker->Groups[0]);
            jobCounts[computationDescription.WorkerGroup][computationId][workerAddress]++;
        }
        for (const auto& [workerGroup, computationCounts] : jobCounts) {
            EXPECT_EQ(std::ssize(computationCounts), ComputationCountByGroup.at(workerGroup));
            for (const auto& [computationId, workerCounts] : computationCounts) {
                EXPECT_EQ(std::ssize(workerCounts), WorkerCountByGroup.at(workerGroup));
                auto jobCounts = MapValues(workerCounts);
                ASSERT_LE(std::ranges::max(jobCounts), std::ranges::min(jobCounts) + 1) << Format("Computation %v is not distributed equally", computationId);
            }
        }
        DistributeJobs();
        ASSERT_EQ(FlowView->State->ExecutionSpec->Layout->GetUpdated(), 0);
    };

    for (bool cpuAwareBalancer : {true, false}) {
        runTest({1}, {{12}}, cpuAwareBalancer);
        runTest({3}, {{12, 9, 6}}, cpuAwareBalancer);
        runTest({1, 1}, {{12}, {12}}, cpuAwareBalancer);
        runTest({3, 3}, {{12}, {12}}, cpuAwareBalancer);
        runTest({3, 3, 1}, {{12}, {12}, {3}}, cpuAwareBalancer);
        runTest({3, 3, 1}, {{12, 6}, {12, 9}, {3}}, cpuAwareBalancer);

        int numGroups = MaxThreads - 1;
        std::vector<int> workerCounts(numGroups);
        std::vector<std::vector<int>> partitionCounts(numGroups);
        for (int i = 0; i < numGroups; i++) {
            workerCounts[i] = 1;
            partitionCounts[i].push_back(5);
        }
        runTest(workerCounts, partitionCounts, cpuAwareBalancer);
    }
}

////////////////////////////////////////////////////////////////////////////////

void SimulateJobFinished(
    const TFlowViewPtr& flowView,
    const TPartitionId& partitionId,
    const TError& error)
{
    const auto& layout = flowView->State->ExecutionSpec->Layout;
    const auto& partition = layout->Partitions.at(partitionId);
    YT_VERIFY(partition->CurrentJobId.has_value());
    const auto& jobId = *partition->CurrentJobId;

    auto& status = flowView->Feedback->PartitionJobStatuses[partitionId];
    if (!status) {
        status = New<TPartitionJobStatus>();
    }
    if (!status->CurrentJobStatus) {
        status->CurrentJobStatus = New<TJobStatus>();
    }
    ToProto(status->CurrentJobStatus->mutable_job_id(), jobId);
    status->CurrentJobStatus->set_is_finished(true);
    ToProto(status->CurrentJobStatus->mutable_error(), error);
    // Epoch must be non-zero: UpdatePartition asserts StateEpoch != 0.
    status->CurrentJobStatus->set_epoch(1);
    status->CurrentJobStatus->set_update_time(TInstant::Now().MicroSeconds());
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TJobBalancerTest, KeyCountFailureSnapshotSurvivesOrdinaryCleanup)
{
    Reset();
    PrepareBalancerTest(1, {TComputationDescription{2, {}}}, 1, TDuration::MilliSeconds(50));
    auto dynamic = CloneYsonStruct(FlowView->State->ExecutionSpec->DynamicPipelineSpec->GetValue());
    const auto& id = FlowView->State->ExecutionSpec->PipelineSpec->GetValue()->Computations.begin()->first;
    auto computation = New<TDynamicComputationSpec>();

    dynamic->Computations[id] = computation;
    JobManager->Reconfigure(dynamic);
    DistributeJobs();
    auto& layout = FlowView->State->ExecutionSpec->Layout;
    const auto partition = layout->Partitions.begin()->second;
    ASSERT_TRUE(partition->CurrentJobId);
    const auto jobId = *partition->CurrentJobId;
    SimulateJobFinished(FlowView, partition->PartitionId, TError(NFlow::EErrorCode::PartitionKeyLimitExceeded, "Key limit"));
    auto& status = FlowView->Feedback->PartitionJobStatuses[partition->PartitionId]->CurrentJobStatus;
    const auto key = *partition->LowerKey == MinKey() ? MakeKey(0u) : *partition->LowerKey;
    ToProto(status->mutable_observed_keys(), THashMap<TKey, TInstant>{{key, TInstant::Now()}});
    FlowView->State->StartMutation();
    JobManager->BeginIteration(FlowView);
    JobManager->RemoveFailedJobs(FlowView);
    FlowView->State->CommitMutation();
    EXPECT_TRUE(layout->Jobs.contains(jobId));
    EXPECT_EQ(status->observed_keys().entries().size(), 1u);
}

TEST_F(TJobBalancerTest, GracefulShutdownErrorJobCompletesOnTargetWorker)
{
    // Same scenario as GracefulMoveJobCompletesOnTargetWorker, but the worker reports
    // the typed GracefulShutdown error instead of a clean OK status. This is the path
    // taken by upgraded workers — the controller must not depend on ephemeral state
    // alone to recognize a graceful finish.

    Reset();
    constexpr int kWorkerCount = 2;
    constexpr int kPartitionCount = 4;

    std::vector<TComputationDescription> computationDescriptions;
    computationDescriptions.push_back(TComputationDescription{kPartitionCount, {}});
    PrepareBalancerTest(kWorkerCount, computationDescriptions, /*exceedCountAllowed*/ 1, TDuration::MilliSeconds(50));

    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->GracefulMove = true;
        JobManager->Reconfigure(dynamicSpec);
    }

    {
        FlowView->State->StartMutation();
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        for (const auto& [partitionId, partition] : layout->Partitions) {
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->Generation = TUniqueSeqNo(1);
            job->WorkerAddress = GetWorkerAddress(0);
            job->WorkerIncarnationId = FlowView->State->Workers.at(GetWorkerAddress(0))->IncarnationId;
            job->PartitionId = partitionId;
            layout->CreateJob(job);
        }
        FlowView->State->CommitMutation();
    }

    SetCpuLoadUniform();

    {
        FlowView->State->StartMutation();
        JobManager->DistributeJobs(FlowView);
        FlowView->State->CommitMutation();
    }

    std::vector<TPartitionId> pendingPartitions;
    for (const auto& [partitionId, ephemeralState] : FlowView->EphemeralState->Partitions) {
        if (ephemeralState && ephemeralState->PendingGracefulRebalanceWorkerAddress.has_value()) {
            pendingPartitions.push_back(partitionId);
        }
    }
    ASSERT_GT(std::ssize(pendingPartitions), 0);

    auto gracefulError = TError(NFlow::EErrorCode::GracefulShutdown, "Job finished by graceful shutdown signal");
    for (const auto& partitionId : pendingPartitions) {
        SimulateJobFinished(FlowView, partitionId, gracefulError);
    }

    {
        FlowView->State->StartMutation();
        JobManager->CheckCompletedPartitions(FlowView);
        FlowView->State->CommitMutation();
    }

    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    for (const auto& partitionId : pendingPartitions) {
        auto* ephemeralStatePtr = FlowView->EphemeralState->Partitions.FindPtr(partitionId);
        ASSERT_TRUE(ephemeralStatePtr && *ephemeralStatePtr);
        EXPECT_FALSE((*ephemeralStatePtr)->PendingGracefulRebalanceWorkerAddress.has_value());

        if ((*ephemeralStatePtr)->DynamicPartitionSpec) {
            EXPECT_FALSE((*ephemeralStatePtr)->DynamicPartitionSpec->FinishAfterCurrentEpoch);
        }

        const auto& partition = layout->Partitions.at(partitionId);
        EXPECT_EQ(partition->State, EPartitionState::Executing)
            << "Partition must stay Executing across a graceful rebalance";
        ASSERT_TRUE(partition->CurrentJobId.has_value());
        const auto& newJob = layout->Jobs.at(*partition->CurrentJobId);
        EXPECT_EQ(newJob->WorkerAddress, GetWorkerAddress(1))
            << "New job must be on the target worker after graceful rebalance";
        EXPECT_GT(newJob->Generation, TUniqueSeqNo(1));
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TJobBalancerTest, GracefulShutdownErrorTargetWorkerGone)
{
    // Regression test for YTFLOW-538: when a partition reports the typed
    // GracefulShutdown error and the target worker has gone, the partition must
    // not be mistaken for a real completion (it must NOT advance to Completing).
    // The old job is dropped by RemoveFailedJobs and the balancer reschedules it
    // on the next tick.

    Reset();
    constexpr int kWorkerCount = 2;
    constexpr int kPartitionCount = 4;

    std::vector<TComputationDescription> computationDescriptions;
    computationDescriptions.push_back(TComputationDescription{kPartitionCount, {}});
    PrepareBalancerTest(kWorkerCount, computationDescriptions, /*exceedCountAllowed*/ 1, TDuration::MilliSeconds(50));

    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->GracefulMove = true;
        JobManager->Reconfigure(dynamicSpec);
    }

    {
        FlowView->State->StartMutation();
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        for (const auto& [partitionId, partition] : layout->Partitions) {
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->WorkerAddress = GetWorkerAddress(0);
            job->WorkerIncarnationId = FlowView->State->Workers.at(GetWorkerAddress(0))->IncarnationId;
            job->PartitionId = partitionId;
            layout->CreateJob(job);
        }
        FlowView->State->CommitMutation();
    }

    SetCpuLoadUniform();

    {
        FlowView->State->StartMutation();
        JobManager->DistributeJobs(FlowView);
        FlowView->State->CommitMutation();
    }

    std::vector<TPartitionId> pendingPartitions;
    for (const auto& [partitionId, ephemeralState] : FlowView->EphemeralState->Partitions) {
        if (ephemeralState && ephemeralState->PendingGracefulRebalanceWorkerAddress.has_value()) {
            pendingPartitions.push_back(partitionId);
        }
    }
    ASSERT_GT(std::ssize(pendingPartitions), 0);

    FlowView->State->Workers.erase(GetWorkerAddress(1));

    auto gracefulError = TError(NFlow::EErrorCode::GracefulShutdown, "Job finished by graceful shutdown signal");
    for (const auto& partitionId : pendingPartitions) {
        SimulateJobFinished(FlowView, partitionId, gracefulError);
    }

    {
        FlowView->State->StartMutation();
        JobManager->CheckCompletedPartitions(FlowView);
        JobManager->RemoveFailedJobs(FlowView);
        FlowView->State->CommitMutation();
    }

    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    for (const auto& partitionId : pendingPartitions) {
        const auto& partition = layout->Partitions.at(partitionId);
        EXPECT_EQ(partition->State, EPartitionState::Executing)
            << "Partition must stay Executing when graceful target worker is gone (YTFLOW-538 regression)";
        EXPECT_FALSE(partition->CurrentJobId.has_value())
            << "Old job must be dropped (RemoveFailedJobs handles it) when graceful target worker is gone";
    }

    // The next scheduling iteration drops the now-invalid intent before it places the next
    // job, so the rescheduled job does not inherit the graceful shutdown signal.
    {
        FlowView->State->StartMutation();
        JobManager->CancelInvalidGracefulRebalances(FlowView);
        JobManager->DistributeJobs(FlowView);
        FlowView->State->CommitMutation();
    }

    for (const auto& partitionId : pendingPartitions) {
        ASSERT_TRUE(layout->Partitions.at(partitionId)->CurrentJobId.has_value())
            << "Partition must be rescheduled after the graceful rebalance is cancelled";

        auto* ephemeralStatePtr = FlowView->EphemeralState->Partitions.FindPtr(partitionId);
        ASSERT_TRUE(ephemeralStatePtr && *ephemeralStatePtr);
        EXPECT_FALSE((*ephemeralStatePtr)->PendingGracefulRebalanceWorkerAddress.has_value())
            << "Pending graceful rebalance must be cancelled when the target worker is gone";
        EXPECT_FALSE((*ephemeralStatePtr)->DynamicPartitionSpec->FinishAfterCurrentEpoch)
            << "Rescheduled job must not inherit the cancelled graceful shutdown signal";
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TJobBalancerTest, InvalidGracefulRebalanceIsCancelledBeforeJobFinishes)
{
    // A pending move whose target worker has gone must be dropped as soon as the balancer
    // notices, without waiting for the current job to finish. The worker re-reads
    // FinishAfterCurrentEpoch from the spec delivered with every heartbeat, so cancelling
    // early leaves the running job in place instead of costing a shutdown and a reschedule.

    Reset();
    constexpr int kWorkerCount = 2;
    constexpr int kPartitionCount = 4;

    std::vector<TComputationDescription> computationDescriptions;
    computationDescriptions.push_back(TComputationDescription{kPartitionCount, {}});
    PrepareBalancerTest(kWorkerCount, computationDescriptions, /*exceedCountAllowed*/ 1, TDuration::MilliSeconds(50));

    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->GracefulMove = true;
        JobManager->Reconfigure(dynamicSpec);
    }

    {
        FlowView->State->StartMutation();
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        for (const auto& [partitionId, partition] : layout->Partitions) {
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->WorkerAddress = GetWorkerAddress(0);
            job->WorkerIncarnationId = FlowView->State->Workers.at(GetWorkerAddress(0))->IncarnationId;
            job->PartitionId = partitionId;
            layout->CreateJob(job);
        }
        FlowView->State->CommitMutation();
    }

    SetCpuLoadUniform();

    {
        FlowView->State->StartMutation();
        JobManager->DistributeJobs(FlowView);
        FlowView->State->CommitMutation();
    }

    std::vector<TPartitionId> pendingPartitions;
    for (const auto& [partitionId, ephemeralState] : FlowView->EphemeralState->Partitions) {
        if (ephemeralState && ephemeralState->PendingGracefulRebalanceWorkerAddress.has_value()) {
            pendingPartitions.push_back(partitionId);
        }
    }
    ASSERT_GT(std::ssize(pendingPartitions), 0);

    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    THashMap<TPartitionId, TJobId> jobsBeforeCancel;
    for (const auto& partitionId : pendingPartitions) {
        const auto& partition = layout->Partitions.at(partitionId);
        ASSERT_TRUE(partition->CurrentJobId.has_value())
            << "A gracefully stopped partition keeps its job until the job actually finishes";
        jobsBeforeCancel[partitionId] = *partition->CurrentJobId;
    }

    // The move target goes away while the jobs are still running.
    FlowView->State->Workers.erase(GetWorkerAddress(1));

    {
        FlowView->State->StartMutation();
        JobManager->CancelInvalidGracefulRebalances(FlowView);
        FlowView->State->CommitMutation();
    }

    for (const auto& partitionId : pendingPartitions) {
        auto* ephemeralStatePtr = FlowView->EphemeralState->Partitions.FindPtr(partitionId);
        ASSERT_TRUE(ephemeralStatePtr && *ephemeralStatePtr);
        EXPECT_FALSE((*ephemeralStatePtr)->PendingGracefulRebalanceWorkerAddress.has_value())
            << "A move to a worker that no longer exists must be dropped";
        EXPECT_FALSE((*ephemeralStatePtr)->DynamicPartitionSpec->FinishAfterCurrentEpoch)
            << "Cancelling the move must also withdraw the graceful shutdown signal";

        const auto& partition = layout->Partitions.at(partitionId);
        ASSERT_TRUE(partition->CurrentJobId.has_value())
            << "The running job must survive the cancellation";
        EXPECT_EQ(*partition->CurrentJobId, jobsBeforeCancel[partitionId])
            << "Cancelling early must not restart the job";
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TJobBalancerTest, KeyCountImmediateMoveReusesReleasedCapacity)
{
    PrepareBalancerTest(2, {{.PartitionCount = 4}});
    auto dynamic = CloneYsonStruct(FlowView->CurrentDynamicSpec->GetValue());
    dynamic->JobManager->GracefulMove = false;
    const auto& controller = GetOrCrash(JobManager->GetComputationControllers(), GetComputationId(0));
    DynamicPointerCast<TPartitioningSpec>(controller->GetParametersBase())->KeyCountPartitioning->Enable = true;
    GetOrCrash(dynamic->Computations, GetComputationId(0))->Parameters->AddChild("max_partition_count", NYTree::ConvertToNode(4));
    JobManager->Reconfigure(dynamic);

    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    FlowView->State->StartMutation();
    for (const auto& [id, partition] : layout->Partitions) {
        auto job = New<TJob>();
        job->JobId = TJobId(TGuid::Create());
        job->PartitionId = id;
        job->WorkerAddress = GetWorkerAddress(0);
        job->WorkerIncarnationId = GetOrCrash(FlowView->State->Workers, GetWorkerAddress(0))->IncarnationId;
        layout->CreateJob(job);
    }
    FlowView->State->CommitMutation();
    SetCpuLoadUniform();

    FlowView->State->StartMutation();
    JobManager->DistributeJobs(FlowView);
    EXPECT_EQ(layout->Jobs.size(), 4u);
    EXPECT_GT(GetJobCountOnWorker()[GetWorkerAddress(1)], 0);
    FlowView->State->CommitMutation();
}

TEST_F(TJobBalancerTest, KeyCountSchedulesReplacementWhilePreviousPartitionDrains)
{
    PrepareBalancerTest(2, {{.PartitionCount = 2}});
    auto dynamic = CloneYsonStruct(FlowView->CurrentDynamicSpec->GetValue());
    auto computation = GetOrCrash(dynamic->Computations, GetComputationId(0));
    const auto& controller = GetOrCrash(JobManager->GetComputationControllers(), GetComputationId(0));
    DynamicPointerCast<TPartitioningSpec>(controller->GetParametersBase())->KeyCountPartitioning->Enable = true;
    computation->Parameters->AddChild("max_partition_count", NYTree::ConvertToNode(1));
    JobManager->Reconfigure(dynamic);
    FlowView->CurrentDynamicSpec->TrySetValue(dynamic, TestVersionProvider());
    FlowView->State->ExecutionSpec->DynamicPipelineSpec->TrySetValue(dynamic, TestVersionProvider());
    const auto ids = GetPartitionIds();
    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    FlowView->State->StartMutation();
    auto retiring = CloneYsonStruct(GetOrCrash(layout->Partitions, ids[0]));
    retiring->State = EPartitionState::Interrupting;
    layout->UpdatePartition(retiring);
    JobManager->DistributeJobs(FlowView);
    EXPECT_EQ(layout->Jobs.size(), 2u);
    EXPECT_TRUE(GetOrCrash(layout->Partitions, ids[0])->CurrentJobId);
    EXPECT_TRUE(GetOrCrash(layout->Partitions, ids[1])->CurrentJobId);
    FlowView->State->CommitMutation();
}

TEST_F(TJobBalancerTest, GracefulMoveDisabledDoesImmediateStop)
{
    // When GracefulMove=false, the balancer must immediately remove the job
    // (stopJob) rather than setting PendingGracefulRebalanceWorkerAddress.
    // After DistributeJobs, the partition should have no job and no pending
    // graceful rebalance state.

    Reset();
    constexpr int kWorkerCount = 2;
    constexpr int kPartitionCount = 4;

    std::vector<TComputationDescription> computationDescriptions;
    computationDescriptions.push_back(TComputationDescription{kPartitionCount, {}});
    PrepareBalancerTest(kWorkerCount, computationDescriptions, /*exceedCountAllowed*/ 1, TDuration::MilliSeconds(50));

    // Explicitly disable graceful move (it is on by default) — this test covers the
    // immediate stop-and-recreate path.
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->GracefulMove = false;
        JobManager->Reconfigure(dynamicSpec);
    }

    // Put all partitions on worker 0.
    {
        FlowView->State->StartMutation();
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        for (const auto& [partitionId, partition] : layout->Partitions) {
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->WorkerAddress = GetWorkerAddress(0);
            job->WorkerIncarnationId = FlowView->State->Workers.at(GetWorkerAddress(0))->IncarnationId;
            job->PartitionId = partitionId;
            layout->CreateJob(job);
        }
        FlowView->State->CommitMutation();
    }

    SetCpuLoadUniform();

    // DistributeJobs: balancer should immediately stop and recreate jobs (no graceful).
    {
        FlowView->State->StartMutation();
        JobManager->DistributeJobs(FlowView);
        FlowView->State->CommitMutation();
    }

    // Verify: no partition has PendingGracefulRebalanceWorkerAddress set.
    for (const auto& [partitionId, ephemeralState] : FlowView->EphemeralState->Partitions) {
        if (ephemeralState) {
            EXPECT_FALSE(ephemeralState->PendingGracefulRebalanceWorkerAddress.has_value())
                << "GracefulMove=false must not set PendingGracefulRebalanceWorkerAddress";
        }
    }

    // Verify: the balancer redistributed jobs — worker 1 now has some jobs.
    const auto& jobCountOnWorker1 = GetJobCountOnWorker();
    EXPECT_GT(jobCountOnWorker1.count(GetWorkerAddress(1)) > 0 ? jobCountOnWorker1.at(GetWorkerAddress(1)) : 0, 0)
        << "Worker 1 must have received jobs after immediate rebalance";
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TJobBalancerTest, GracefulMoveNoRebalanceWhilePending)
{
    // Scenario:
    //   - 2 workers, all partitions initially assigned to worker 0 (worker 1 is empty).
    //   - GracefulMove is enabled.
    //   - First DistributeJobs: balancer sees imbalance and initiates graceful moves
    //     (sets PendingGracefulRebalanceWorkerAddress on some partitions).
    //   - Second DistributeJobs: balancer must NOT propose new moves for partitions that
    //     are already pending graceful migration. Without the fix, the balancer would see
    //     those partitions still on worker 0 and try to move them again.

    Reset();
    constexpr int kWorkerCount = 2;
    constexpr int kPartitionCount = 4;

    std::vector<TComputationDescription> computationDescriptions;
    computationDescriptions.push_back(TComputationDescription{kPartitionCount, {}});
    // Prepare with GracefulMove enabled from the start.
    PrepareBalancerTest(kWorkerCount, computationDescriptions, /*exceedCountAllowed*/ 1, TDuration::MilliSeconds(50));

    // Enable GracefulMove on the dynamic spec and reconfigure.
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->GracefulMove = true;
        JobManager->Reconfigure(dynamicSpec);
    }

    // Assign all partitions to worker 0 only (worker 1 gets nothing) to create maximum imbalance.
    {
        FlowView->State->StartMutation();
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        for (const auto& [partitionId, partition] : layout->Partitions) {
            auto job = New<TJob>();
            job->JobId = TJobId(TGuid::Create());
            job->WorkerAddress = GetWorkerAddress(0);
            job->WorkerIncarnationId = FlowView->State->Workers.at(GetWorkerAddress(0))->IncarnationId;
            job->PartitionId = partitionId;
            layout->CreateJob(job);
        }
        FlowView->State->CommitMutation();
    }

    // Set uniform CPU load so the balancer has reliable metrics.
    SetCpuLoadUniform();

    auto countPendingGraceful = [&] {
        int count = 0;
        for (const auto& [partitionId, ephemeralState] : FlowView->EphemeralState->Partitions) {
            if (ephemeralState && ephemeralState->PendingGracefulRebalanceWorkerAddress.has_value()) {
                count++;
            }
        }
        return count;
    };

    auto distributeOnce = [&] {
        FlowView->State->StartMutation();
        JobManager->DistributeJobs(FlowView);
        FlowView->State->CommitMutation();
    };

    // Drive the balancer until it has proposed every graceful move the imbalance needs. This can take
    // more than one call: a single DistributeJobs only commits the moves that fit in one wall-clock
    // slow-balancing window (RebalanceSyncPeriod, throttled by RebalanceActionMinTime), so the number
    // of moves per call is machine/load dependent. The pending set only grows here (no job finishes,
    // so nothing clears a pending move) and is bounded by the moves the imbalance needs, so it
    // saturates after a few calls. Iterating a fixed, generous number of times removes the timing
    // dependence that used to make this test flaky (pending after call 1 could be 1 instead of 2).
    for (int i = 0; i < 10; ++i) {
        distributeOnce();
    }
    int pendingConverged = countPendingGraceful();
    ASSERT_GT(pendingConverged, 0) << "Expected some partitions to be pending graceful rebalance";

    // Once converged, further calls must not change the pending set: already-pending partitions are
    // treated as already on their target worker, so the balancer proposes no new moves for them — and
    // the remaining layout is balanced, so it proposes none for the others either.
    distributeOnce();
    ASSERT_EQ(countPendingGraceful(), pendingConverged)
        << "Balancer must not initiate new graceful moves once all pending migrations are in flight";
}

////////////////////////////////////////////////////////////////////////////////

// Tests for RebalanceMinCpuSpread mechanism.
// RebalanceMinCpuSpread controls whether deferred (slow) rebalancing actions
// are applied based on the current CPU spread (max - min CPU usage) across workers.
// If the spread is below the threshold, slow actions are suppressed.
// These tests use the synchronous balancer to avoid async complexity.
//
// Common topology used by these tests:
//   - 3 workers.
//   - 3 computations: two "filler" ones (12 and 18 partitions, uniform load) plus
//     a target computation (index 2) with 14 partitions, 3 of which deviate with
//     a 2x CPU load factor. The filler computations dilute the per-worker coefficient
//     so the fast (greedy) balancer cannot fix the imbalance and only the slow
//     (deferred merge) balancer is able to reduce it.
static const std::vector<TComputationDescription> RebalanceMinCpuSpreadTopology = {
    {12, {}},
    {18, {}},
    {14, {{3, 2}}},
};

TEST_F(TJobBalancerTest, RebalanceMinCpuSpreadSuppressesSlowActionsWhenBelowThreshold)
{
    // Scenario:
    //   - RebalanceMinCpuSpread is set to a very large value (1e9) BEFORE any slow balancing
    //     can take place, so slow actions are always suppressed.
    //   - We verify that after many iterations the CPU imbalance is NOT reduced
    //     and remains close to the initial imbalance.

    Reset();
    PrepareBalancerTest(3, RebalanceMinCpuSpreadTopology, /*exceedCountAllowed*/ 1, TDuration::MilliSeconds(50));

    // Set the impossibly large threshold BEFORE any DistributeJobs call.
    // This ensures slow actions are suppressed from the very first iteration.
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->DisableEvenLoadGate = std::nullopt;                                 // Enable the even-load gate.
        GetOrInsertEvenLoadThresholds(dynamicSpec->JobManager, EBalanceResource::Cpu)->Spread = 1e9; // Impossibly large threshold.
        JobManager->Reconfigure(dynamicSpec);
    }

    DistributeJobs();
    InitializeCpuLoadDeviatingPartitions();

    // Capture the baseline imbalance right after partitions are populated with
    // deviating CPU load. This ensures the scenario is non-trivial: the imbalance
    // must already be significant, otherwise the "no reduction" check is vacuous.
    SetCpuLoadDeviatingPartitions();
    double diameterBefore = GetMinMaxDiffCpuLoad(GetComputationId(2));
    ASSERT_GE(diameterBefore, 2 * BaseCpuLoad)
        << "Test setup must produce a significant initial CPU imbalance";

    // Run many iterations — slow actions should be suppressed throughout.
    for (int i = 0; i < 20; ++i) {
        SetCpuLoadDeviatingPartitions();
        DistributeJobs();
    }

    SetCpuLoadDeviatingPartitions();
    double diameterAfter = GetMinMaxDiffCpuLoad(GetComputationId(2));

    // The CPU imbalance must NOT have been reduced.
    // Without slow balancing, the deviating partitions stay concentrated, so the
    // final spread should remain close to the initial baseline (allow a small
    // tolerance for any incidental fast-balancer effects).
    EXPECT_GT(diameterAfter, BaseCpuLoad)
        << "Slow actions must be suppressed when RebalanceMinCpuSpread is above the actual CPU spread; "
           "CPU imbalance must remain above one partition's worth";
    EXPECT_GE(diameterAfter, 0.9 * diameterBefore)
        << "Slow actions must be suppressed: the final imbalance must stay close to the baseline";
}

TEST_F(TJobBalancerTest, RebalanceMinCpuSpreadAllowsSlowActionsWhenAboveThreshold)
{
    // Scenario:
    //   - With RebalanceMinCpuSpread = 0 (disabled), slow actions are applied normally
    //     and the CPU imbalance is reduced.
    //   - We verify that after many iterations the CPU imbalance IS reduced
    //     compared to the initial baseline.

    Reset();
    PrepareBalancerTest(3, RebalanceMinCpuSpreadTopology, /*exceedCountAllowed*/ 1, TDuration::MilliSeconds(50));

    // Explicitly set RebalanceMinCpuSpread to 0 (disabled) BEFORE any DistributeJobs call
    // to mirror the structure of the suppressed-mode test. Although 0.0 is the default,
    // setting it explicitly removes any hidden dependency on defaults.
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->DisableEvenLoadGate = true; // Bypass the even-load gate.
        JobManager->Reconfigure(dynamicSpec);
    }

    DistributeJobs();
    InitializeCpuLoadDeviatingPartitions();

    // Capture baseline imbalance to make sure the scenario is non-trivial.
    SetCpuLoadDeviatingPartitions();
    double diameterBefore = GetMinMaxDiffCpuLoad(GetComputationId(2));
    ASSERT_GE(diameterBefore, 2 * BaseCpuLoad)
        << "Test setup must produce a significant initial CPU imbalance";

    // Run many iterations — slow actions should be applied, reducing CPU imbalance.
    for (int i = 0; i < 20; ++i) {
        SetCpuLoadDeviatingPartitions();
        DistributeJobs();
    }

    SetCpuLoadDeviatingPartitions();
    double diameterAfter = GetMinMaxDiffCpuLoad(GetComputationId(2));

    // The CPU imbalance must have been reduced to at most BaseCpuLoad (one partition's worth).
    EXPECT_LE(diameterAfter, BaseCpuLoad)
        << "Slow actions must be applied when RebalanceMinCpuSpread is 0 (disabled)";
    EXPECT_LT(diameterAfter, diameterBefore)
        << "Slow actions must reduce the imbalance compared to the baseline";
}

TEST_F(TJobBalancerTest, RebalanceMinCpuSpreadTransitionFromSuppressedToAllowed)
{
    // Scenario:
    //   - Start with RebalanceMinCpuSpread set very high (suppressed).
    //   - Verify imbalance is not reduced.
    //   - Then lower RebalanceMinCpuSpread to 0 (disabled).
    //   - Verify imbalance IS reduced after more iterations.

    Reset();
    PrepareBalancerTest(3, RebalanceMinCpuSpreadTopology, /*exceedCountAllowed*/ 1, TDuration::MilliSeconds(50));

    // Phase 1: suppress slow actions with a very high threshold from the start.
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->DisableEvenLoadGate = std::nullopt; // Enable the even-load gate.
        GetOrInsertEvenLoadThresholds(dynamicSpec->JobManager, EBalanceResource::Cpu)->Spread = 1e9;
        JobManager->Reconfigure(dynamicSpec);
    }

    DistributeJobs();
    InitializeCpuLoadDeviatingPartitions();

    // Capture baseline imbalance to ensure the scenario is non-trivial.
    SetCpuLoadDeviatingPartitions();
    double diameterBaseline = GetMinMaxDiffCpuLoad(GetComputationId(2));
    ASSERT_GE(diameterBaseline, 2 * BaseCpuLoad)
        << "Test setup must produce a significant initial CPU imbalance";

    for (int i = 0; i < 10; ++i) {
        SetCpuLoadDeviatingPartitions();
        DistributeJobs();
    }

    SetCpuLoadDeviatingPartitions();
    double diameterSuppressed = GetMinMaxDiffCpuLoad(GetComputationId(2));

    // Sanity check between phases: while suppressed the imbalance must remain high.
    ASSERT_GT(diameterSuppressed, BaseCpuLoad)
        << "While slow actions are suppressed, CPU imbalance must remain above one partition's worth; "
           "without this check Phase 2's reduction would be ambiguous";

    // Phase 2: enable slow actions by bypassing the even-load gate.
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->DisableEvenLoadGate = true;
        JobManager->Reconfigure(dynamicSpec);
    }

    for (int i = 0; i < 20; ++i) {
        SetCpuLoadDeviatingPartitions();
        DistributeJobs();
    }

    SetCpuLoadDeviatingPartitions();
    double diameterAllowed = GetMinMaxDiffCpuLoad(GetComputationId(2));

    // After enabling, the imbalance must be reduced compared to the suppressed phase.
    EXPECT_LT(diameterAllowed, diameterSuppressed)
        << "Slow actions must be applied after RebalanceMinCpuSpread is lowered to 0";
    EXPECT_LE(diameterAllowed, BaseCpuLoad)
        << "CPU imbalance must be reduced to at most one partition's worth after enabling slow actions";
}

TEST_F(TJobBalancerTest, RebalanceMinCpuSpreadTransitionAcrossIntermediateThresholds)
{
    // Scenario:
    //   - Same topology as the other RebalanceMinCpuSpread* tests; the initial
    //     per-computation CPU imbalance is 2 * BaseCpuLoad = 200.
    //   - Phase 1: set RebalanceMinCpuSpread to 250, which is STRICTLY ABOVE
    //     the initial cluster CPU spread. Slow actions must be suppressed and
    //     the imbalance must remain near the baseline.
    //   - Phase 2: lower RebalanceMinCpuSpread to 150, which is STRICTLY BELOW
    //     the current cluster CPU spread. Slow actions must run and reduce
    //     the imbalance to at most one partition's worth.
    // This complements the suppressed (1e9) <-> allowed (0.0) transition test
    // by exercising finite-but-effective intermediate threshold values.

    Reset();
    PrepareBalancerTest(3, RebalanceMinCpuSpreadTopology, /*exceedCountAllowed*/ 1, TDuration::MilliSeconds(50));

    // Phase 1: threshold above the actual spread => slow actions suppressed.
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->DisableEvenLoadGate = std::nullopt;                                // Enable the even-load gate.
        GetOrInsertEvenLoadThresholds(dynamicSpec->JobManager, EBalanceResource::Cpu)->Ratio = 1.0; // Make the spread the only binding criterion.
        GetOrInsertEvenLoadThresholds(dynamicSpec->JobManager, EBalanceResource::Cpu)->Spread = 250.0;
        JobManager->Reconfigure(dynamicSpec);
    }

    DistributeJobs();
    InitializeCpuLoadDeviatingPartitions();

    SetCpuLoadDeviatingPartitions();
    double diameterBaseline = GetMinMaxDiffCpuLoad(GetComputationId(2));
    ASSERT_GE(diameterBaseline, 2 * BaseCpuLoad)
        << "Test setup must produce a significant initial CPU imbalance";

    for (int i = 0; i < 10; ++i) {
        SetCpuLoadDeviatingPartitions();
        DistributeJobs();
    }

    SetCpuLoadDeviatingPartitions();
    double diameterSuppressed = GetMinMaxDiffCpuLoad(GetComputationId(2));

    // Threshold (250) is above the cluster CPU spread, so slow actions are
    // suppressed and the imbalance must stay close to the baseline.
    ASSERT_GT(diameterSuppressed, BaseCpuLoad)
        << "Threshold 250 must suppress slow actions while initial cluster spread is below it";
    ASSERT_GE(diameterSuppressed, 0.9 * diameterBaseline)
        << "Threshold 250 must suppress slow actions: imbalance must remain close to the baseline";

    // Phase 2: lower threshold below the current spread => slow actions allowed.
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        GetOrInsertEvenLoadThresholds(dynamicSpec->JobManager, EBalanceResource::Cpu)->Spread = 150.0;
        JobManager->Reconfigure(dynamicSpec);
    }

    for (int i = 0; i < 20; ++i) {
        SetCpuLoadDeviatingPartitions();
        DistributeJobs();
    }

    SetCpuLoadDeviatingPartitions();
    double diameterAllowed = GetMinMaxDiffCpuLoad(GetComputationId(2));

    // With threshold (150) below the current spread, slow actions resume and
    // must reduce the imbalance to at most one partition's worth.
    EXPECT_LT(diameterAllowed, diameterSuppressed)
        << "Lowering RebalanceMinCpuSpread below the current spread must allow slow actions to reduce the imbalance";
    EXPECT_LE(diameterAllowed, BaseCpuLoad)
        << "CPU imbalance must be reduced to at most one partition's worth after lowering the threshold";
}

// The even-load gate (WorkerLoadUneven) lives in shared code: DoBalanceSync runs the same
// RebalanceJobs (DoFastBalancing) and ShouldApplySlowActionsNow as the async fiber, so the gate
// behaves identically under the synchronous balancer. This test pins that down with the production
// default thresholds (so the max/min ratio criterion — neutralized in the tests above — is the
// binding one): the topology's imbalance has a worker-CPU ratio below RebalanceMinCpuRatio (1.2),
// so the gate suppresses rebalancing even though the absolute spread and relative deviation are
// above their thresholds. Setting DisableEvenLoadGate then lets the same synchronous balancer
// reduce the imbalance.
TEST_F(TJobBalancerTest, EvenLoadGateGatesSynchronousBalancerWithDefaultThresholds)
{
    Reset();
    PrepareBalancerTest(3, RebalanceMinCpuSpreadTopology, /*exceedCountAllowed*/ 1, TDuration::MilliSeconds(50));

    // Enable the gate with the production default thresholds (RebalanceMinCpuSpread = 1,
    // RebalanceMinCpuRatio = 1.2; RebalanceTargetDeviation = 0.01 is set by PrepareBalancerTest).
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->DisableEvenLoadGate = std::nullopt;
        JobManager->Reconfigure(dynamicSpec);
    }

    DistributeJobs();
    InitializeCpuLoadDeviatingPartitions();

    SetCpuLoadDeviatingPartitions();
    double diameterBaseline = GetMinMaxDiffCpuLoad(GetComputationId(2));
    ASSERT_GE(diameterBaseline, 2 * BaseCpuLoad)
        << "Test setup must produce a significant initial CPU imbalance";

    // The worker-CPU ratio is below RebalanceMinCpuRatio, so the gate suppresses rebalancing: the
    // synchronous balancer leaves the imbalance near the baseline.
    for (int i = 0; i < 20; ++i) {
        SetCpuLoadDeviatingPartitions();
        DistributeJobs();
    }
    SetCpuLoadDeviatingPartitions();
    EXPECT_GE(GetMinMaxDiffCpuLoad(GetComputationId(2)), 0.9 * diameterBaseline)
        << "The even-load gate must suppress the synchronous balancer when the worker-CPU ratio is "
           "below RebalanceMinCpuRatio, even though spread and relative deviation are above theirs";

    // Bypass the gate: the same synchronous balancer now reduces the imbalance.
    {
        auto dynamicSpec = FlowView->CurrentDynamicSpec->GetValue();
        dynamicSpec->JobManager->DisableEvenLoadGate = true;
        JobManager->Reconfigure(dynamicSpec);
    }
    for (int i = 0; i < 20; ++i) {
        SetCpuLoadDeviatingPartitions();
        DistributeJobs();
    }
    SetCpuLoadDeviatingPartitions();
    EXPECT_LE(GetMinMaxDiffCpuLoad(GetComputationId(2)), BaseCpuLoad)
        << "DisableEvenLoadGate must let the synchronous balancer reduce the imbalance";
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TJobBalancerTest, AlwaysOnLoadingWorkerDoesNotReceiveJobs)
{
    for (bool asyncBalancer : {false, true}) {
        SCOPED_TRACE(asyncBalancer);
        Reset();
        PrepareBalancerTest(
            /*workerCount*/ 2,
            {{.PartitionCount = 10}},
            /*exceedCountAllowed*/ 1,
            TDuration::MilliSeconds(50),
            /*cpuAwareBalancer*/ true,
            asyncBalancer);
        auto spec = FlowView->State->ExecutionSpec->PipelineSpec->GetValue();
        auto resource = MakeSimpleResourceSpec();
        resource->AlwaysOn = true;
        const TResourceId resourceId("always_on");
        spec->Resources.emplace(resourceId, resource);
        auto description = New<TResourceDescription>();
        description->Controller = false;
        GetOrCrash(spec->Computations, GetComputationId(0))->RequiredResourceIds.emplace(resourceId, description);
        FlowView->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Working, TestVersionProvider());

        FlowView->State->StartMutation();
        EnsureResourceInstances(FlowView);
        FlowView->State->CommitMutation();
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        ASSERT_EQ(layout->ResourceInstances.size(), 2u);
        TWorkerResourceStatusPtr loadingStatus;
        for (const auto& [instanceId, instance] : layout->ResourceInstances) {
            auto status = New<TWorkerStatus>();
            status->WorkerIncarnationId = instance->WorkerIncarnationId;
            auto instanceStatus = New<TWorkerResourceStatus>();
            instanceStatus->ResourceId = resourceId;
            instanceStatus->LoadState = EResourceLoadState::Loading;
            status->ResourceInstanceStatuses.emplace(instanceId, instanceStatus);
            FlowView->Feedback->WorkerStatuses[instance->WorkerAddress] = status;
            if (instance->WorkerAddress == GetWorkerAddress(1)) {
                loadingStatus = instanceStatus;
            }
        }

        FlowView->State->StartMutation();
        JobManager->DistributeJobs(FlowView);
        FlowView->State->CommitMutation();
        EXPECT_EQ(layout->Jobs.size(), 0u);

        for (auto& [_, status] : GetOrCrash(FlowView->Feedback->WorkerStatuses, GetWorkerAddress(0))->ResourceInstanceStatuses) {
            status->LoadState = EResourceLoadState::Loaded;
        }

        auto dynamicSpec = CloneYsonStruct(FlowView->CurrentDynamicSpec->GetValue());
        dynamicSpec->JobManager->MinimumWorkerCount = 2;
        JobManager->Reconfigure(dynamicSpec);
        FlowView->State->StartMutation();
        JobManager->DistributeJobs(FlowView);
        FlowView->State->CommitMutation();
        EXPECT_EQ(layout->Jobs.size(), 0u);
        EXPECT_FALSE(StatusProfiler->GetStatus().Errors.empty());

        dynamicSpec->JobManager->MinimumWorkerCount = 1;
        JobManager->Reconfigure(dynamicSpec);
        DistributeJobs();
        EXPECT_EQ(GetJobCountOnWorker()[GetWorkerAddress(0)], 10);
        EXPECT_EQ(GetJobCountOnWorker()[GetWorkerAddress(1)], 0);
        EXPECT_EQ(layout->ResourceInstances.size(), 2u);

        const auto partitionId = GetPartitionIds().front();
        auto partitionState = FlowView->EphemeralState->GetPartitionState(partitionId);
        partitionState->PendingGracefulRebalanceWorkerAddress = GetWorkerAddress(1);
        partitionState->DynamicPartitionSpec->FinishAfterCurrentEpoch = true;
        if (!asyncBalancer) {
            SetCpuLoadUniform();
            THashSet<TJobId> jobIds;
            for (const auto& [jobId, _] : layout->Jobs) {
                jobIds.insert(jobId);
            }

            FlowView->State->StartMutation();
            JobManager->DistributeJobs(FlowView);
            FlowView->State->CommitMutation();
            for (auto jobId : jobIds) {
                EXPECT_TRUE(layout->Jobs.contains(jobId));
            }

            EXPECT_EQ(GetJobCountOnWorker()[GetWorkerAddress(1)], 0);
        }

        SimulateJobFinished(FlowView, partitionId, TError(NFlow::EErrorCode::GracefulShutdown, "Job finished by graceful shutdown signal"));

        FlowView->State->StartMutation();
        JobManager->CheckCompletedPartitions(FlowView);
        JobManager->RemoveFailedJobs(FlowView);
        FlowView->State->CommitMutation();
        EXPECT_FALSE(GetOrCrash(layout->Partitions, partitionId)->CurrentJobId.has_value());
        EXPECT_FALSE(partitionState->PendingGracefulRebalanceWorkerAddress.has_value());
        EXPECT_FALSE(partitionState->DynamicPartitionSpec->FinishAfterCurrentEpoch);
        EXPECT_EQ(GetJobCountOnWorker()[GetWorkerAddress(1)], 0);

        DistributeJobs();
        EXPECT_EQ(GetJobCountOnWorker()[GetWorkerAddress(0)], 10);
        EXPECT_EQ(GetJobCountOnWorker()[GetWorkerAddress(1)], 0);

        if (!asyncBalancer) {
            loadingStatus->LoadState = EResourceLoadState::Loaded;
            SetCpuLoadUniform();
            auto balancerSpec = CloneYsonStruct(FlowView->CurrentDynamicSpec->GetValue()->JobManager);
            balancerSpec->AsyncBalancing = true;
            balancerSpec->RebalanceDelayAfterPipelineSync = TDuration::Zero();
            auto synchronizer = NBalancer::CreateBalanceAsyncSynchronizer(NProfiling::TProfiler(), TWorkerGroupId());
            auto balance = [&] {
                FlowView->State->StartMutation();
                auto result = synchronizer->DoBalance(
                    FlowView,
                    JobManager->GetComputationControllers(),
                    balancerSpec,
                    TDuration::Seconds(1),
                    EPipelineState::Working);
                FlowView->State->CommitMutation();
                return result;
            };

            synchronizer->StartBalancing(JobManagerContext->Invoker);
            auto planned = balance();
            auto deadline = TInstant::Now() + MaxBalanceWait;
            while (planned.Actions.empty() && TInstant::Now() < deadline) {
                NConcurrency::TDelayedExecutor::WaitForDuration(MinBalanceStep);
                planned = balance();
            }

            synchronizer->StopBalancing();
            ASSERT_FALSE(planned.Actions.empty());
            THashSet<TPartitionId> movedPartitions;
            for (const auto& action : planned.Actions) {
                if (action.Type == NBalancer::ERebalanceActionType::Add && action.WorkerAddress == GetWorkerAddress(1)) {
                    movedPartitions.insert(action.PartitionId);
                }
            }

            ASSERT_FALSE(movedPartitions.empty());
            loadingStatus->LoadState = EResourceLoadState::Loading;
            for (const auto& action : balance().Actions) {
                EXPECT_FALSE(movedPartitions.contains(action.PartitionId));
            }

            loadingStatus->LoadState = EResourceLoadState::Loaded;
            DistributeJobs();
            EXPECT_GT(GetJobCountOnWorker()[GetWorkerAddress(1)], 0);
        }
    }
}

TEST_F(TJobBalancerTest, PreloadAddActionAppliedToWorkerSpecs)
{
    // Verify that when DoBalance (ResourceQueue) emits a PreloadResourceAction of type Add,
    // DistributeJobs correctly inserts the resource into layout->WorkerSpecs[worker].PreloadResources.

    Reset();

    const TResourceId resId = TResourceId("res_preload");
    const TComputationId compId = TComputationId("Computation0");
    const std::string workerAddress = "flow0";

    // Build spec with one computation that requires a preloadable resource.
    auto spec = New<TPipelineSpec>();
    auto resourceSpec = MakeSimpleResourceSpec();
    resourceSpec->PreloadRequired = true;
    spec->Resources[resId] = resourceSpec;

    auto computationSpec = CreateGenericComputationSpec<TSimpleComputation>();
    // TResourceDescription defaults Controller=true (from spec.cpp), so we must set it to false
    // to avoid ResourceManager_->Load() being called for a preload-required resource that has
    // no preload scheduled yet.
    auto resourceDescription = New<TResourceDescription>();
    resourceDescription->Controller = false;
    computationSpec->RequiredResourceIds[resId] = resourceDescription;
    spec->Computations[compId] = computationSpec;

    auto dynamicSpec = New<TDynamicPipelineSpec>();
    dynamicSpec->JobManager->BalancerType = EJobBalancerType::ResourceQueue;
    dynamicSpec->JobManager->AsyncBalancing = false;
    dynamicSpec->Computations[compId] = New<TDynamicComputationSpec>();
    dynamicSpec->Computations[compId]->Parameters->AddChild("desired_partition_count", NYTree::ConvertToNode(1u));

    Prepare(spec, dynamicSpec);

    // Create partitions.
    FlowView->State->StartMutation();
    JobManager->DoPartitioning(FlowView);
    FlowView->State->CommitMutation();

    // Add a worker.
    auto worker = New<NFlow::TWorker>();
    worker->RpcAddress = workerAddress;
    worker->IncarnationId = TIncarnationId(TGuid::Create());
    FlowView->State->Workers[workerAddress] = worker;

    // Assign the partition to the worker (so ResourceQueue balancer sees it as a computation worker).
    {
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        ASSERT_EQ(layout->Partitions.size(), 1u);
        const auto partitionId = layout->Partitions.begin()->first;

        FlowView->State->StartMutation();
        auto job = New<TJob>();
        job->JobId = TJobId(TGuid::Create());
        job->WorkerAddress = workerAddress;
        job->WorkerIncarnationId = FlowView->State->Workers.at(workerAddress)->IncarnationId;
        job->PartitionId = partitionId;
        layout->CreateJob(job);
        FlowView->State->CommitMutation();

        // Add partition job status so the balancer has metrics.
        auto partitionJobStatus = New<TPartitionJobStatus>();
        partitionJobStatus->CurrentJobStatus = New<TJobStatus>();
        ToProto(partitionJobStatus->CurrentJobStatus->mutable_job_id(), job->JobId);
        partitionJobStatus->CurrentJobStatus->set_start_time((TInstant::Now() - TDuration::Hours(1)).MicroSeconds());
        auto inputMetrics = New<TNodeInputMetrics>();
        inputMetrics->Global.MessagesPerSecond = 1.0;
        ToProto(partitionJobStatus->CurrentJobStatus->mutable_input_metrics(), *inputMetrics);
        FlowView->Feedback->PartitionJobStatuses[partitionId] = partitionJobStatus;
    }

    // Run DistributeJobs — ResourceQueue balancer should emit a PreloadAdd for the worker.
    auto requestedAfter = TInstant::Now();
    FlowView->State->StartMutation();
    JobManager->DistributeJobs(FlowView);
    FlowView->State->CommitMutation();
    auto requestedBefore = TInstant::Now();

    // Verify: WorkerSpecs[workerAddress].PreloadResources contains resId, stamped with the incarnation.
    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    auto* workerSpec = layout->WorkerSpecs.FindPtr(workerAddress);
    ASSERT_TRUE(workerSpec != nullptr) << "WorkerSpecs must have an entry for the worker after PreloadAdd";
    ASSERT_TRUE(*workerSpec != nullptr);
    EXPECT_TRUE((*workerSpec)->PreloadResources.contains(resId))
        << "PreloadResources must contain the preloadable resource after DistributeJobs applies PreloadAdd action";
    ASSERT_TRUE((*workerSpec)->WorkerIncarnationId);
    EXPECT_EQ(*(*workerSpec)->WorkerIncarnationId, worker->IncarnationId);
    auto requestTime = GetOrCrash((*workerSpec)->PreloadRequestTimes, resId);
    EXPECT_GE(requestTime, requestedAfter);
    EXPECT_LE(requestTime, requestedBefore);
}

////////////////////////////////////////////////////////////////////////////////

//! The first preload action for a new incarnation of the address replaces the spec of the previous
//! incarnation instead of extending it: the new incarnation has none of its resources.
TEST_F(TJobBalancerTest, PreloadSpecOfPreviousIncarnationIsReplaced)
{
    Reset();

    const TResourceId resId = TResourceId("res_preload");
    const TResourceId staleResId = TResourceId("res_stale");
    const TComputationId compId = TComputationId("Computation0");
    const std::string workerAddress = "flow0";

    auto spec = New<TPipelineSpec>();
    auto resourceSpec = MakeSimpleResourceSpec();
    resourceSpec->PreloadRequired = true;
    spec->Resources[resId] = resourceSpec;
    spec->Resources[staleResId] = resourceSpec;

    auto computationSpec = CreateGenericComputationSpec<TSimpleComputation>();
    auto resourceDescription = New<TResourceDescription>();
    resourceDescription->Controller = false;
    computationSpec->RequiredResourceIds[resId] = resourceDescription;
    spec->Computations[compId] = computationSpec;

    auto dynamicSpec = New<TDynamicPipelineSpec>();
    dynamicSpec->JobManager->BalancerType = EJobBalancerType::ResourceQueue;
    dynamicSpec->JobManager->AsyncBalancing = false;
    dynamicSpec->Computations[compId] = New<TDynamicComputationSpec>();
    dynamicSpec->Computations[compId]->Parameters->AddChild("desired_partition_count", NYTree::ConvertToNode(1u));

    Prepare(spec, dynamicSpec);

    FlowView->State->StartMutation();
    JobManager->DoPartitioning(FlowView);
    FlowView->State->CommitMutation();

    auto worker = New<NFlow::TWorker>();
    worker->RpcAddress = workerAddress;
    worker->IncarnationId = TIncarnationId(TGuid::Create());
    FlowView->State->Workers[workerAddress] = worker;

    // The previous incarnation was issued the stale resource.
    {
        FlowView->State->StartMutation();
        auto staleSpec = New<TWorkerSpec>();
        staleSpec->PreloadResources.insert(staleResId);
        staleSpec->WorkerIncarnationId = TIncarnationId(TGuid::Create());
        FlowView->State->ExecutionSpec->Layout->WorkerSpecs.insert_or_assign(workerAddress, staleSpec);
        FlowView->State->CommitMutation();
    }

    // The stray partition makes the balancer plan the worker and issue a preload for resId.
    FlowView->State->StartMutation();
    JobManager->DistributeJobs(FlowView);
    FlowView->State->CommitMutation();

    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    auto* workerSpec = layout->WorkerSpecs.FindPtr(workerAddress);
    ASSERT_TRUE(workerSpec != nullptr);
    EXPECT_TRUE((*workerSpec)->PreloadResources.contains(resId));
    EXPECT_FALSE((*workerSpec)->PreloadResources.contains(staleResId));
    ASSERT_TRUE((*workerSpec)->WorkerIncarnationId);
    EXPECT_EQ(*(*workerSpec)->WorkerIncarnationId, worker->IncarnationId);
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TJobBalancerTest, PreloadDelActionAppliedToWorkerSpecs)
{
    // Verify that when DoBalance (ResourceQueue) emits a PreloadResourceAction of type Del,
    // DistributeJobs correctly removes the resource from layout->WorkerSpecs[worker].PreloadResources.
    //
    // Scenario: a preloadable resource was issued to a worker, but the resource is no longer
    // required by any computation (orphaned preload). The balancer should emit a Del.

    Reset();

    const TResourceId resId = TResourceId("res_preload");
    const TComputationId compId = TComputationId("Computation0");
    const std::string workerAddress = "flow0";

    // Build spec: computation does NOT require resId (resId is an orphaned preloadable resource).
    auto spec = New<TPipelineSpec>();
    auto resourceSpec = MakeSimpleResourceSpec();
    resourceSpec->PreloadRequired = true;
    spec->Resources[resId] = resourceSpec;

    // Computation uses a different (non-preloadable) resource.
    const TResourceId otherResId = TResourceId("res_other");
    auto otherResourceSpec = MakeSimpleResourceSpec();
    otherResourceSpec->PreloadRequired = false;
    spec->Resources[otherResId] = otherResourceSpec;

    auto computationSpec = CreateGenericComputationSpec<TSimpleComputation>();
    auto resourceDescription = New<TResourceDescription>();
    resourceDescription->Controller = false;
    computationSpec->RequiredResourceIds[otherResId] = resourceDescription;
    spec->Computations[compId] = computationSpec;

    auto dynamicSpec = New<TDynamicPipelineSpec>();
    dynamicSpec->JobManager->BalancerType = EJobBalancerType::ResourceQueue;
    dynamicSpec->JobManager->AsyncBalancing = false;
    dynamicSpec->Computations[compId] = New<TDynamicComputationSpec>();
    dynamicSpec->Computations[compId]->Parameters->AddChild("desired_partition_count", NYTree::ConvertToNode(1u));

    Prepare(spec, dynamicSpec);
    FlowView->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Working, TestVersionProvider());

    // Create partitions.
    FlowView->State->StartMutation();
    JobManager->DoPartitioning(FlowView);
    FlowView->State->CommitMutation();

    // Add a worker.
    auto worker = New<NFlow::TWorker>();
    worker->RpcAddress = workerAddress;
    FlowView->State->Workers[workerAddress] = worker;

    // Pre-populate WorkerSpecs: the worker has resId issued (orphaned — not required by any computation).
    {
        FlowView->State->StartMutation();
        auto workerSpec = New<TWorkerSpec>();
        workerSpec->PreloadResources.insert(resId);
        workerSpec->PreloadRequestTimes[resId] = TInstant::Now() - TDuration::Hours(1);
        FlowView->State->ExecutionSpec->Layout->WorkerSpecs.insert_or_assign(workerAddress, workerSpec);
        FlowView->State->CommitMutation();
    }

    // Run DistributeJobs — ResourceQueue balancer should emit a PreloadDel for the worker
    // because resId is not required by any computation (orphaned preload).
    FlowView->State->StartMutation();
    JobManager->DistributeJobs(FlowView);
    FlowView->State->CommitMutation();

    // Verify: WorkerSpecs[workerAddress].PreloadResources no longer contains resId.
    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    auto* workerSpec = layout->WorkerSpecs.FindPtr(workerAddress);
    // Either the entry is gone or the resource is removed — both are correct.
    if (workerSpec && *workerSpec) {
        EXPECT_FALSE((*workerSpec)->PreloadResources.contains(resId))
            << "PreloadResources must not contain the resource after DistributeJobs applies PreloadDel action";
        EXPECT_FALSE((*workerSpec)->PreloadRequestTimes.contains(resId));
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TJobBalancerTest, PreloadAddPreservesExistingResources)
{
    // Verify that when DistributeJobs applies a PreloadAdd action for a new resource (resIdB),
    // it preserves any resources already present in WorkerSpecs[worker].PreloadResources (resIdA).

    Reset();

    const TResourceId resIdA = TResourceId("res_existing");
    const TResourceId resIdB = TResourceId("res_new");
    const TComputationId compId = TComputationId("Computation0");
    const std::string workerAddress = "flow0";

    // Build spec: computation requires resIdB (preloadable).
    // resIdA is also preloadable but not required by any computation (already issued manually).
    auto spec = New<TPipelineSpec>();
    auto resourceSpecA = MakeSimpleResourceSpec();
    resourceSpecA->PreloadRequired = true;
    spec->Resources[resIdA] = resourceSpecA;
    auto resourceSpecB = MakeSimpleResourceSpec();
    resourceSpecB->PreloadRequired = true;
    spec->Resources[resIdB] = resourceSpecB;

    auto computationSpec = CreateGenericComputationSpec<TSimpleComputation>();
    auto resourceDescriptionB = New<TResourceDescription>();
    resourceDescriptionB->Controller = false;
    computationSpec->RequiredResourceIds[resIdB] = resourceDescriptionB;
    spec->Computations[compId] = computationSpec;

    auto dynamicSpec = New<TDynamicPipelineSpec>();
    dynamicSpec->JobManager->BalancerType = EJobBalancerType::ResourceQueue;
    dynamicSpec->JobManager->AsyncBalancing = false;
    dynamicSpec->Computations[compId] = New<TDynamicComputationSpec>();
    dynamicSpec->Computations[compId]->Parameters->AddChild("desired_partition_count", NYTree::ConvertToNode(1u));

    Prepare(spec, dynamicSpec);

    // Create partitions.
    FlowView->State->StartMutation();
    JobManager->DoPartitioning(FlowView);
    FlowView->State->CommitMutation();

    // Add a worker.
    auto worker = New<NFlow::TWorker>();
    worker->RpcAddress = workerAddress;
    FlowView->State->Workers[workerAddress] = worker;

    // Pre-populate WorkerSpecs with resIdA already present.
    {
        FlowView->State->StartMutation();
        auto workerSpec = New<TWorkerSpec>();
        workerSpec->PreloadResources.insert(resIdA);
        FlowView->State->ExecutionSpec->Layout->WorkerSpecs.insert_or_assign(workerAddress, workerSpec);
        FlowView->State->CommitMutation();
    }

    // Assign the partition to the worker so the balancer emits PreloadAdd for resIdB.
    {
        const auto& layout = FlowView->State->ExecutionSpec->Layout;
        ASSERT_EQ(layout->Partitions.size(), 1u);
        const auto partitionId = layout->Partitions.begin()->first;

        FlowView->State->StartMutation();
        auto job = New<TJob>();
        job->JobId = TJobId(TGuid::Create());
        job->WorkerAddress = workerAddress;
        job->WorkerIncarnationId = FlowView->State->Workers.at(workerAddress)->IncarnationId;
        job->PartitionId = partitionId;
        layout->CreateJob(job);
        FlowView->State->CommitMutation();

        auto partitionJobStatus = New<TPartitionJobStatus>();
        partitionJobStatus->CurrentJobStatus = New<TJobStatus>();
        ToProto(partitionJobStatus->CurrentJobStatus->mutable_job_id(), job->JobId);
        partitionJobStatus->CurrentJobStatus->set_start_time((TInstant::Now() - TDuration::Hours(1)).MicroSeconds());
        auto inputMetrics = New<TNodeInputMetrics>();
        inputMetrics->Global.MessagesPerSecond = 1.0;
        ToProto(partitionJobStatus->CurrentJobStatus->mutable_input_metrics(), *inputMetrics);
        FlowView->Feedback->PartitionJobStatuses[partitionId] = partitionJobStatus;
    }

    // Run DistributeJobs.
    FlowView->State->StartMutation();
    JobManager->DistributeJobs(FlowView);
    FlowView->State->CommitMutation();

    // Verify: WorkerSpecs[workerAddress].PreloadResources contains resIdB (newly added by PreloadAdd).
    const auto& layout = FlowView->State->ExecutionSpec->Layout;
    auto* workerSpec = layout->WorkerSpecs.FindPtr(workerAddress);
    ASSERT_TRUE(workerSpec != nullptr) << "WorkerSpecs must have an entry for the worker";
    ASSERT_TRUE(*workerSpec != nullptr);
    EXPECT_TRUE((*workerSpec)->PreloadResources.contains(resIdB))
        << "PreloadResources must contain resIdB after DistributeJobs applies PreloadAdd action";
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NController
