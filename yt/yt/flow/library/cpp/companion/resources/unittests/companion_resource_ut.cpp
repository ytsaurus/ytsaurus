#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/companion/client/companion_model.h>

#include <yt/yt/flow/library/cpp/companion/resources/companion_resource.h>

#include <yt/yt/flow/library/cpp/companion/transform_companion_computation.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/partition_buffer_state.h>
#include <yt/yt/flow/library/cpp/common/resource_manager.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/client/hedging/unittests/mock/cache.h>

#include <yt/yt/client/unittests/mock/client.h>
#include <yt/yt/client/unittests/mock/timestamp_provider.h>

#include <yt/yt/core/actions/cancelable_context.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/library/profiling/solomon/registry.h>

#include <library/cpp/yt/system/spin_lock.h>

#include <algorithm>

namespace NYT::NFlow::NCompanion {
namespace {

using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

struct TResourceExecuteCall
{
    TResourceId ResourceId;
    ECompanionResourceCommand Command;
    TYsonString Argument;
};

//! Companion client whose ResourceExecute responses are scripted by the test.
class TFakeCompanionClient
    : public ICompanionClient
{
public:
    //! |statuses| are consumed by successive ResourceExecute calls; Ok when exhausted.
    explicit TFakeCompanionClient(std::vector<ECompanionResourceExecuteStatus> statuses = {})
        : ScriptedStatuses_(std::move(statuses))
    {
        CompanionInfo_ = New<TCompanionInfo>();
    }

    TCompanionResponsePtr DoProcessWithCompanionSync(
        const TCompanionProcessRequestPtr& companionRequest,
        const IExternalPerformanceMetricsReporterPtr& /*reporter*/) override
    {
        auto guard = Guard(Lock_);
        LastBatch_ = companionRequest;
        auto response = New<TCompanionResponse>();
        response->Status = ECompanionResponseStatus::Ok;
        return response;
    }

    TCompanionInfoPtr GetCompanionInfo() override
    {
        auto guard = Guard(Lock_);
        return CompanionInfo_;
    }

    TFuture<void> RemoveJob(const TJobId& /*jobId*/) override
    {
        return OKFuture;
    }

    TFuture<TCompanionJobList> ListJobs() override
    {
        return MakeFuture(TCompanionJobList{});
    }

    TCompanionPutJobResponsePtr PutJob(
        const TCompanionPutJobRequestPtr& putJobRequest,
        const IExternalPerformanceMetricsReporterPtr& /*reporter*/) override
    {
        auto guard = Guard(Lock_);
        Jobs_.push_back(putJobRequest);
        auto response = New<TCompanionPutJobResponse>();
        response->Status = ECompanionResponseStatus::Ok;
        return response;
    }

    std::vector<TCompanionPutJobRequestPtr> GetJobs() const
    {
        auto guard = Guard(Lock_);
        return Jobs_;
    }

    TCompanionProcessRequestPtr GetLastBatch() const
    {
        auto guard = Guard(Lock_);
        return LastBatch_;
    }

    TFuture<TCompanionOrderedSourceExecuteResponsePtr> OrderedSourceExecute(
        const TCompanionOrderedSourceExecuteRequestPtr& /*request*/) override
    {
        YT_UNIMPLEMENTED();
    }

    TFuture<TCompanionResourceExecuteResponsePtr> ResourceExecute(
        const TResourceId& resourceId,
        ECompanionResourceCommand command,
        const TYsonString& argument) override
    {
        auto guard = Guard(Lock_);
        auto callIndex = Calls_.size();
        Calls_.push_back({resourceId, command, argument});
        if (auto it = DeferredResponses_.find(callIndex); it != DeferredResponses_.end()) {
            return it->second;
        }
        auto response = New<TCompanionResourceExecuteResponse>();
        response->Status = callIndex < ScriptedStatuses_.size()
            ? ScriptedStatuses_[callIndex]
            : ECompanionResourceExecuteStatus::Ok;
        if (response->Status != ECompanionResourceExecuteStatus::Ok) {
            response->Error = TError("Scripted failure");
        }
        return MakeFuture(std::move(response));
    }

    TPromise<TCompanionResourceExecuteResponsePtr> DeferResponse(size_t callIndex)
    {
        auto promise = NewPromise<TCompanionResourceExecuteResponsePtr>();
        auto guard = Guard(Lock_);
        DeferredResponses_[callIndex] = promise.ToFuture();
        return promise;
    }

    std::vector<TResourceExecuteCall> GetCalls() const
    {
        auto guard = Guard(Lock_);
        return Calls_;
    }

    int GetCommandCount(ECompanionResourceCommand command) const
    {
        auto guard = Guard(Lock_);
        int result = 0;
        for (const auto& call : Calls_) {
            result += call.Command == command ? 1 : 0;
        }
        return result;
    }

private:
    const std::vector<ECompanionResourceExecuteStatus> ScriptedStatuses_;

    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    TCompanionInfoPtr CompanionInfo_;
    std::vector<TCompanionPutJobRequestPtr> Jobs_;
    TCompanionProcessRequestPtr LastBatch_;
    std::vector<TResourceExecuteCall> Calls_;
    THashMap<size_t, TFuture<TCompanionResourceExecuteResponsePtr>> DeferredResponses_;
};

using TFakeCompanionClientPtr = TIntrusivePtr<TFakeCompanionClient>;

////////////////////////////////////////////////////////////////////////////////

//! Script only the middle resource's first update to leaf generation one.
class TDependencyRetryClient
    : public TFakeCompanionClient
{
public:
    const TPromise<TCompanionResourceExecuteResponsePtr> First = NewPromise<TCompanionResourceExecuteResponsePtr>();
    const TPromise<TCompanionResourceExecuteResponsePtr> Retry = NewPromise<TCompanionResourceExecuteResponsePtr>();

    TFuture<TCompanionResourceExecuteResponsePtr> ResourceExecute(
        const TResourceId& resourceId,
        ECompanionResourceCommand command,
        const TYsonString& argument) override
    {
        if (command == ECompanionResourceCommand::Init && resourceId == TResourceId("middle")) {
            auto init = ConvertTo<TInitResourceCommandArg>(argument);
            if (init.Dependencies.size() == 1 &&
                init.Dependencies.front().ResourceId == TResourceId("leaf") &&
                init.Dependencies.front().ConfigurationGeneration == 1)
            {
                auto guard = Guard(AttemptsLock_);
                Attempts_.push_back(std::move(init));
                return (Attempts_.size() == 1 ? First : Retry).ToFuture();
            }
        }
        return TFakeCompanionClient::ResourceExecute(resourceId, command, argument);
    }

    std::vector<TInitResourceCommandArg> GetAttempts() const
    {
        auto guard = Guard(AttemptsLock_);
        return Attempts_;
    }

private:
    YT_DECLARE_SPIN_LOCK(TSpinLock, AttemptsLock_);
    std::vector<TInitResourceCommandArg> Attempts_;
};

////////////////////////////////////////////////////////////////////////////////

class TTestCompanionComputation
    : public TTransformCompanionComputation
{
public:
    TTestCompanionComputation(
        TComputationContextPtr context,
        TDynamicComputationContextPtr dynamicContext,
        ICompanionClientPtr client)
        : TTransformCompanionComputation(std::move(context), std::move(dynamicContext))
    {
        CompanionClient_ = std::move(client);
        CompanionManager_->RegisterLiveJob(GetJobId(), CompanionClient_);
        CompanionInfo_ = CompanionClient_->GetCompanionInfo();
        UpdateWatermarkState(New<TWatermarkState>());
        ApplyPendingStates();
    }

    using TTransformCompanionComputation::ApplyPendingStates;
    using TTransformCompanionComputation::PutJobInfoToCompanionWithReconfigure;
    using TTransformCompanionComputation::PutRequiredCompanionResourcesToCompanion;
    using TTransformCompanionComputation::PutRequiredCompanionResourcesToCompanionWithReconfigure;

    void ProcessBatch()
    {
        DoProcessWithCompanion(CreateCompanionRequest<TCompanionProcessRequest>());
    }
};

////////////////////////////////////////////////////////////////////////////////

//! Companion resource with the client minting stubbed out by the test.
class TTestCompanionResource
    : public TCompanionResource
{
public:
    TTestCompanionResource(
        TResourceContextPtr context,
        TDynamicResourceContextPtr dynamicContext,
        ICompanionClientPtr client)
        : TCompanionResource(std::move(context), std::move(dynamicContext))
        , Client_(std::move(client))
    { }

    using TCompanionResource::GetCompanionClient;

protected:
    ICompanionClientPtr CreateCompanionClient(
        const THashMap<TResourceId, IResourcePtr>& /*dependencies*/) const override
    {
        return Client_;
    }

private:
    const ICompanionClientPtr Client_;
};

using TTestCompanionResourcePtr = TIntrusivePtr<TTestCompanionResource>;

////////////////////////////////////////////////////////////////////////////////

class TDelayedCompanionResource
    : public TTestCompanionResource
{
public:
    using TTestCompanionResource::TTestCompanionResource;

    void SetDelayPreparation(bool value)
    {
        auto guard = Guard(Lock_);
        DelayPreparation_ = value;
    }

    size_t GetPendingPreparationCount() const
    {
        auto guard = Guard(Lock_);
        return PendingPreparations_.size();
    }

    void SetUncancelablePreparation(bool value)
    {
        auto guard = Guard(Lock_);
        UncancelablePreparation_ = value;
    }

    TPromise<TResourceRevisionPtr> GetPreparationPromise(int index) const
    {
        auto guard = Guard(Lock_);
        return PendingPreparations_.at(index);
    }

    void CompletePreparation(int index, const TResourceRevisionPtr& revision)
    {
        TPromise<TResourceRevisionPtr> promise;
        {
            auto guard = Guard(Lock_);
            promise = PendingPreparations_.at(index);
        }
        promise.Set(revision);
    }

    void FailPreparation(int index, const TError& error)
    {
        TPromise<TResourceRevisionPtr> promise;
        {
            auto guard = Guard(Lock_);
            promise = PendingPreparations_.at(index);
        }
        promise.Set(error);
    }

protected:
    TFuture<TResourceRevisionPtr> PrepareResourceRevision(
        const TResourceRevisionPtr& targetRevision) override
    {
        auto guard = Guard(Lock_);
        if (!DelayPreparation_) {
            return MakeFuture(targetRevision);
        }
        auto promise = NewPromise<TResourceRevisionPtr>();
        PendingPreparations_.push_back(promise);
        return UncancelablePreparation_ ? promise.ToFuture().ToUncancelable() : promise.ToFuture();
    }

private:
    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    bool DelayPreparation_ = false;
    bool UncancelablePreparation_ = false;
    std::vector<TPromise<TResourceRevisionPtr>> PendingPreparations_;
};

using TDelayedCompanionResourcePtr = TIntrusivePtr<TDelayedCompanionResource>;

////////////////////////////////////////////////////////////////////////////////

class TSwitchingResourceManager
    : public IResourceManager
{
public:
    void Set(const TResourceId& resourceId, IResourcePtr resource)
    {
        Resources_[resourceId] = std::move(resource);
    }

    IResourcePtr Get(TResourceInstanceId /*instanceId*/) override
    {
        YT_UNIMPLEMENTED();
    }

    TFuture<void> Load(const THashSet<TResourceInstanceId>& /*instanceIds*/) override
    {
        YT_UNIMPLEMENTED();
    }

    void FeedStatus(
        TResourceInstanceId /*instanceId*/,
        i64 /*morePushedToQueue*/,
        i64 /*moreFetchedFromQueue*/) override
    {
        YT_UNIMPLEMENTED();
    }

    THashMap<TResourceInstanceId, TWorkerResourceStatusPtr> CollectResourceInstanceStatuses() override
    {
        YT_UNIMPLEMENTED();
    }

    void ReconfigureInstances(
        const THashMap<TResourceId, TResourceSpecPtr>& /*resourceSpecs*/,
        const THashMap<TResourceInstanceId, TResourceInstancePtr>& /*instances*/,
        const THashMap<TResourceInstanceId, TResourceInstanceDynamicSpecPtr>& /*dynamicSpecs*/) override
    {
        YT_UNIMPLEMENTED();
    }

    IResourcePtr Get(TResourceId resourceId) override
    {
        return GetOrCrash(Resources_, resourceId);
    }

    TFuture<void> Load(TResourceId /*resourceId*/) override
    {
        return OKFuture;
    }

    TFuture<void> LoadRequiredResources(const THashSet<TResourceId>& /*resourceIds*/) override
    {
        return OKFuture;
    }

    void FeedStatus(TResourceId /*resourceId*/, i64 /*morePushedToQueue*/, i64 /*moreFetchedFromQueue*/) override
    { }

    void Reconfigure(
        const THashMap<TResourceId, TDynamicResourceSpecPtr>& /*dynamicSpecs*/,
        const THashMap<TResourceId, TResourceRevisionPtr>& /*targetRevisions*/) override
    { }

    THashMap<TResourceId, TWorkerResourceStatusPtr> CollectResourceStatuses() override
    {
        return {};
    }

    void UpdatePreloadedResources(const THashSet<TResourceId>& /*resourceIds*/) override
    { }

    THashMap<TResourceId, EPreloadedResourceState> GetPreloadedStates() const override
    {
        return {};
    }

    THashMap<TResourceId, TResourceInstanceState> GetResourceInstanceStates() const override
    {
        return {};
    }

private:
    THashMap<TResourceId, IResourcePtr> Resources_;
};

using TSwitchingResourceManagerPtr = TIntrusivePtr<TSwitchingResourceManager>;

////////////////////////////////////////////////////////////////////////////////

class TCompanionResourceTest
    : public ::testing::Test
{
protected:
    NConcurrency::TActionQueuePtr ActionQueue_ = New<NConcurrency::TActionQueue>("Test");

    TResourceContextPtr CreateResourceContext(
        const std::string& keepAliveInterval = "60s",
        const std::string& initMinBackoff = "1ms",
        const TResourceId& resourceId = TResourceId("my_resource"),
        std::optional<std::pair<TResourceId, TResourceId>> companionDependency = std::nullopt,
        int initRetryCount = 3)
    {
        auto context = New<TResourceContext>();
        context->ResourceId = resourceId;
        context->ResourceInstanceId = TResourceInstanceId(TGuid::Create());
        context->ResourceSpec = ConvertTo<TResourceSpecPtr>(TYsonString(Format(R""""(
            {
                resource_class_name="NYT::NFlow::NCompanion::TCompanionResource";
                parameters={
                    companion_resource_class="com.example.MyResource";
                    keep_alive_interval="%v";
                    init_backoff={
                        invocation_count=%v;
                        min_backoff="%v";
                        max_backoff="30s";
                    };
                };
            }
        )"""",
            keepAliveInterval,
            initRetryCount,
            initMinBackoff)));
        if (companionDependency) {
            auto description = New<TResourceDescription>();
            description->Alias = companionDependency->second;
            context->ResourceSpec->Dependencies[companionDependency->first] = std::move(description);
        }
        context->Invoker = ActionQueue_->GetInvoker();
        context->Logger = NLogging::TLogger("TestCompanionResource");
        context->StatusProfiler = CreateSyncStatusProfiler();
        return context;
    }

    TTestCompanionResourcePtr CreateLoadedResource(
        const TFakeCompanionClientPtr& client,
        TResourceContextPtr context = nullptr)
    {
        auto resource = New<TTestCompanionResource>(
            context ? std::move(context) : CreateResourceContext(),
            CreateDynamicResourceContext(42),
            client);
        NConcurrency::WaitFor(resource->Load({}))
            .ThrowOnError();
        return resource;
    }

    TDelayedCompanionResourcePtr LoadResource(
        const TFakeCompanionClientPtr& client,
        const TResourceId& resourceId,
        const std::vector<TCompanionResourcePtr>& dependencies = {},
        const std::string& keepAliveInterval = "60s")
    {
        auto context = CreateResourceContext(keepAliveInterval, /*initMinBackoff*/ "50ms", resourceId);
        THashMap<TResourceId, IResourcePtr> byAlias;
        for (const auto& dependency : dependencies) {
            const auto& dependencyId = dependency->GetContext()->ResourceId;
            auto description = New<TResourceDescription>();
            description->Alias = TResourceId(Format("%v_alias", dependencyId));
            byAlias[*description->Alias] = dependency;
            context->ResourceSpec->Dependencies[dependencyId] = std::move(description);
        }
        auto resource = New<TDelayedCompanionResource>(context, CreateDynamicResourceContext(1), client);
        NConcurrency::WaitFor(resource->Load(byAlias))
            .ThrowOnError();
        return resource;
    }

    TIntrusivePtr<TTestCompanionComputation> CreateJob(
        const TFakeCompanionClientPtr& client,
        const TCompanionResourcePtr& root,
        TCancelableContextPtr jobCancelableContext = New<TCancelableContext>())
    {
        auto ytClient = New<::testing::NiceMock<NApi::TMockClient>>();
        ytClient->SetTimestampProvider(New<::testing::NiceMock<NTransactionClient::TMockTimestampProvider>>());
        auto cache = New<::testing::NiceMock<NClient::NHedging::TMockClientsCache>>();
        ON_CALL(*cache, GetClient(::testing::_)).WillByDefault(::testing::Return(ytClient));

        auto managerContext = CreateResourceContext();
        managerContext->ResourceSpec = ConvertTo<TResourceSpecPtr>(TYsonStringBuf(
            R"({resource_class_name="NYT::NFlow::NCompanion::TCompanionManager";parameters={};})"));
        auto context = New<TComputationContext>();
        context->ComputationSpec = New<TComputationSpec>();
        context->ComputationSpec->ComputationClassName = TypeName<TTransformCompanionComputation>();
        auto description = New<TResourceDescription>();
        description->Worker = true;
        description->Alias = TResourceId("view");
        context->ComputationSpec->RequiredResourceIds[root->GetContext()->ResourceId] = description;
        context->StaticResources[*description->Alias] = root;
        context->StaticResources[TResourceId(CompanionManagerAlias)] =
            New<TCompanionManager>(managerContext, CreateDynamicResourceContext(1));
        context->ClientsCache = std::move(cache);
        context->PipelinePath = NYPath::TRichYPath("//pipeline");
        context->PipelinePath.SetCluster("test");
        context->Partition = New<TPartition>();
        context->Partition->ComputationId = TComputationId("mapper");
        context->Partition->PartitionId = TPartitionId(TGuid::Create());
        context->Partition->State = EPartitionState::Executing;
        context->Job = New<TJob>();
        context->Job->JobId = TJobId(TGuid::Create());
        context->JobCancelableContext = std::move(jobCancelableContext);
        context->SerializedInvoker = ActionQueue_->GetInvoker();
        context->PoolInvoker = ActionQueue_->GetInvoker();
        context->StatusProfiler = CreateSyncStatusProfiler();
        context->PartitionBufferState = CreateDetachedPartitionBufferState({});
        context->StreamSpecStorage = New<TComputationStreamSpecStorage>(
            New<TStreamSpecs>(THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>>{}),
            New<NTableClient::TTableSchema>(),
            nullptr);
        return NConcurrency::WaitFor(BIND([context, client] {
            return New<TTestCompanionComputation>(context, CreateJobConfig(), client);
        }).AsyncVia(ActionQueue_->GetInvoker())
                .Run())
            .ValueOrThrow();
    }

    void CompleteDeferredInit(
        const TPromise<TCompanionResourceExecuteResponsePtr>& promise,
        ECompanionResourceExecuteStatus status)
    {
        // The INIT caller has suspended by the time we run on the same FIFO queue.
        // Yield behind its continuation so it reaches MarkApplied or the retry wait.
        NConcurrency::WaitFor(BIND([promise, status] {
            auto response = New<TCompanionResourceExecuteResponse>();
            response->Status = status;
            promise.Set(response);
            NConcurrency::Yield();
        }).AsyncVia(ActionQueue_->GetInvoker())
                .Run())
            .ThrowOnError();
    }

    static TResourceRevisionPtr CreateResourceRevision(
        i64 revisionId,
        const std::string& preparedPath = {})
    {
        auto revision = New<TResourceRevision>();
        revision->RevisionId = revisionId;
        if (!preparedPath.empty()) {
            revision->Spec = ConvertToNode(TYsonString(Format("{prepared_path=%Qv}",
                preparedPath)));
        }
        return revision;
    }

    static TDynamicResourceContextPtr CreateDynamicResourceContext(
        i64 threshold,
        TResourceRevisionPtr targetRevision = nullptr)
    {
        auto dynamicContext = New<TDynamicResourceContext>();
        dynamicContext->DynamicResourceSpec = ConvertTo<TDynamicResourceSpecPtr>(
            TYsonString(Format("{parameters={threshold=%v}}", threshold)));
        dynamicContext->TargetRevision = std::move(targetRevision);
        return dynamicContext;
    }

    static TDynamicComputationContextPtr CreateJobConfig()
    {
        auto dynamic = New<TDynamicComputationContext>();
        dynamic->Throttlers = New<TDynamicPipelineSpec>()->Throttlers;
        dynamic->DynamicComputationSpec = New<TDynamicComputationSpec>();
        dynamic->DynamicPartitionSpec = ConvertTo<TDynamicPartitionSpecPtr>(
            TYsonStringBuf("{computation_partition_spec={};}"));
        return dynamic;
    }
};

TEST(TCompanionResourceParametersTest, KeepAliveIntervalMustBePositive)
{
    auto parse = [] (TStringBuf keepAliveInterval) {
        auto yson = Format(R""""(
            {
                companion_resource_class="com.example.MyResource";
                keep_alive_interval=%v;
            }
        )"""",
            keepAliveInterval);
        return ConvertTo<TCompanionResourceParametersPtr>(TYsonString(yson));
    };

    EXPECT_EQ(TDuration::Seconds(5), parse("\"5s\"")->KeepAliveInterval);
    // A non-positive period turns the keep-alive into an unpaced RPC loop.
    EXPECT_THROW_WITH_SUBSTRING(parse("\"0s\""), "keep_alive_interval");
    EXPECT_THROW_WITH_SUBSTRING(parse("-1000"), "keep_alive_interval");
}

TEST_F(TCompanionResourceTest, LoadSendsInitWithFullSpecs)
{
    auto client = New<TFakeCompanionClient>();
    auto resource = CreateLoadedResource(client);

    auto calls = client->GetCalls();
    ASSERT_EQ(1u, calls.size());
    EXPECT_EQ(TResourceId("my_resource"), calls[0].ResourceId);
    EXPECT_EQ(ECompanionResourceCommand::Init, calls[0].Command);

    auto argument = ConvertTo<IMapNodePtr>(calls[0].Argument);
    auto spec = argument->GetChildOrThrow("spec")->AsMap();
    EXPECT_EQ(
        "NYT::NFlow::NCompanion::TCompanionResource",
        spec->GetChildValueOrThrow<std::string>("resource_class_name"));
    EXPECT_EQ(
        "com.example.MyResource",
        spec->GetChildOrThrow("parameters")->AsMap()->GetChildValueOrThrow<std::string>("companion_resource_class"));
    auto dynamicSpec = argument->GetChildOrThrow("dynamic_spec")->AsMap();
    EXPECT_EQ(
        42,
        dynamicSpec->GetChildOrThrow("parameters")->AsMap()->GetChildValueOrThrow<i64>("threshold"));
    EXPECT_EQ(
        resource->GetContext()->ResourceInstanceId,
        argument->GetChildValueOrThrow<TResourceInstanceId>("incarnation_id"));
    EXPECT_EQ(0u, argument->GetChildValueOrThrow<ui64>("incarnation_generation"));
    EXPECT_EQ(0u, argument->GetChildValueOrThrow<ui64>("configuration_generation"));
    EXPECT_TRUE(argument->GetChildOrThrow("dependencies")->AsList()->GetChildren().empty());
    EXPECT_EQ(ICompanionClientPtr(client), resource->GetCompanionClient());
}

TEST_F(TCompanionResourceTest, LoadRetriesOnErrorThenSucceeds)
{
    auto client = New<TFakeCompanionClient>(std::vector{
        ECompanionResourceExecuteStatus::Error,
        ECompanionResourceExecuteStatus::Ok,
    });
    auto registry = New<NProfiling::TSolomonRegistry>();
    registry->SetWindowSize(12);
    auto context = CreateResourceContext();
    context->Profiler = NProfiling::TProfiler(registry, /*prefix*/ "", /*namespace*/ "");
    auto resource = New<TTestCompanionResource>(
        std::move(context),
        CreateDynamicResourceContext(42),
        client);
    NConcurrency::WaitFor(resource->Load({})).ThrowOnError();

    EXPECT_EQ(2, client->GetCommandCount(ECompanionResourceCommand::Init));

    registry->Collect();
    auto retryCount = BuildYsonNodeFluently()
        .Do([&] (TFluentAny fluent) {
            registry->ReadRecentSensorValues(
                "/companion_resource/init_retry_count",
                /*tags*/ {},
                NProfiling::TReadOptions{},
                fluent);
        });
    EXPECT_EQ(ConvertTo<i64>(retryCount), 1);
}

TEST_F(TCompanionResourceTest, LoadFailsAfterInitBackoffExhaustion)
{
    auto client = New<TFakeCompanionClient>(std::vector{
        ECompanionResourceExecuteStatus::Error,
        ECompanionResourceExecuteStatus::Error,
        ECompanionResourceExecuteStatus::Error,
        ECompanionResourceExecuteStatus::Error,
        ECompanionResourceExecuteStatus::Error,
    });
    auto resource = New<TTestCompanionResource>(
        CreateResourceContext(),
        CreateDynamicResourceContext(42),
        client);

    auto error = NConcurrency::WaitFor(resource->Load({}));
    EXPECT_FALSE(error.IsOK());
    // The backoff is configured for three invocations: the initial attempt plus three retries.
    EXPECT_EQ(4, client->GetCommandCount(ECompanionResourceCommand::Init));
}

TEST_F(TCompanionResourceTest, LoadFailsFastOnResourceNotFound)
{
    auto client = New<TFakeCompanionClient>(std::vector{
        ECompanionResourceExecuteStatus::ResourceNotFound,
    });
    auto resource = New<TTestCompanionResource>(
        CreateResourceContext(),
        CreateDynamicResourceContext(42),
        client);

    auto error = NConcurrency::WaitFor(resource->Load({}));
    EXPECT_FALSE(error.IsOK());
    EXPECT_THAT(
        error.GetMessage(),
        testing::HasSubstr("no factory for the companion resource class"));
    // No retries: the companion code has no such class.
    EXPECT_EQ(1, client->GetCommandCount(ECompanionResourceCommand::Init));
}

TEST_F(TCompanionResourceTest, LoadFailsFastOnUnsupportedCommand)
{
    auto client = New<TFakeCompanionClient>(std::vector{
        ECompanionResourceExecuteStatus::Unsupported,
    });
    auto resource = New<TTestCompanionResource>(
        CreateResourceContext(),
        CreateDynamicResourceContext(42),
        client);

    auto error = NConcurrency::WaitFor(resource->Load({}));
    EXPECT_FALSE(error.IsOK());
    EXPECT_EQ(1, client->GetCommandCount(ECompanionResourceCommand::Init));
}

TEST_F(TCompanionResourceTest, LoadFailsWithoutCompanionManagerDependency)
{
    // The stock resource resolves the manager from the dependencies map.
    auto resource = New<TCompanionResource>(
        CreateResourceContext(),
        CreateDynamicResourceContext(42));

    auto error = NConcurrency::WaitFor(resource->Load({}));
    EXPECT_FALSE(error.IsOK());
    EXPECT_THAT(
        error.GetMessage(),
        testing::HasSubstr("must declare a dependency on a companion manager"));
}

TEST_F(TCompanionResourceTest, ReconfigureSendsConvergentInitWithFreshDynamicSpec)
{
    auto client = New<TFakeCompanionClient>();
    auto resource = CreateLoadedResource(client);

    resource->Reconfigure(CreateDynamicResourceContext(43));

    WaitForPredicate([&] {
        return client->GetCommandCount(ECompanionResourceCommand::Init) >= 2;
    });
    auto calls = client->GetCalls();
    const auto& reconfigureCall = calls.back();
    EXPECT_EQ(ECompanionResourceCommand::Init, reconfigureCall.Command);
    auto argument = ConvertTo<IMapNodePtr>(reconfigureCall.Argument);
    EXPECT_EQ(
        43,
        argument->GetChildOrThrow("dynamic_spec")->AsMap()->GetChildOrThrow("parameters")->AsMap()->GetChildValueOrThrow<i64>("threshold"));
    EXPECT_EQ(
        resource->GetContext()->ResourceInstanceId,
        argument->GetChildValueOrThrow<TResourceInstanceId>("incarnation_id"));
    EXPECT_EQ(1u, argument->GetChildValueOrThrow<ui64>("configuration_generation"));
}

TEST_F(TCompanionResourceTest, DelayedPreparationPublishesAndAdvancesAppliedRevision)
{
    auto client = New<TFakeCompanionClient>();
    auto resource = New<TDelayedCompanionResource>(
        CreateResourceContext(),
        CreateDynamicResourceContext(42),
        client);
    NConcurrency::WaitFor(resource->Load({})).ThrowOnError();
    resource->SetDelayPreparation(true);

    std::atomic<int> stateChangeCount = 0;
    resource->SubscribeCompanionStateChanged(BIND([&] {
        ++stateChangeCount;
    }));

    resource->Reconfigure(CreateDynamicResourceContext(
        43,
        CreateResourceRevision(7)));

    WaitForPredicate([&] {
        return resource->GetPendingPreparationCount() == 1;
    });
    auto pendingState = resource->GetRevisionState();
    EXPECT_FALSE(pendingState.AppliedRevisionId);
    EXPECT_EQ(7, pendingState.TargetRevisionId);
    EXPECT_EQ(1, client->GetCommandCount(ECompanionResourceCommand::Init));
    EXPECT_EQ(0, stateChangeCount.load());

    resource->CompletePreparation(0, CreateResourceRevision(7, "/tmp/prepared"));
    WaitForPredicate([&] {
        return client->GetCommandCount(ECompanionResourceCommand::Init) >= 2;
    });
    auto argument = ConvertTo<TInitResourceCommandArg>(client->GetCalls().back().Argument);
    ASSERT_TRUE(argument.ResourceRevision);
    EXPECT_EQ(7, argument.ResourceRevision->RevisionId);
    EXPECT_EQ(
        "/tmp/prepared",
        argument.ResourceRevision->Spec->AsMap()->GetChildValueOrThrow<std::string>("prepared_path"));
    EXPECT_EQ(1u, argument.ConfigurationGeneration);

    auto appliedState = resource->GetRevisionState();
    EXPECT_EQ(7, appliedState.AppliedRevisionId);
    EXPECT_EQ(7, appliedState.TargetRevisionId);
    EXPECT_EQ(1, stateChangeCount.load());

    auto computationClient = New<TFakeCompanionClient>();
    resource->InitInCompanion(computationClient);
    ASSERT_EQ(1u, computationClient->GetCalls().size());
    auto replayedArgument = ConvertTo<TInitResourceCommandArg>(
        computationClient->GetCalls()[0].Argument);
    EXPECT_EQ(1u, replayedArgument.ConfigurationGeneration);
    ASSERT_TRUE(replayedArgument.ResourceRevision);
    EXPECT_EQ(7, replayedArgument.ResourceRevision->RevisionId);
    EXPECT_EQ(1, stateChangeCount.load());
}

class TCompanionResourceStopTest
    : public TCompanionResourceTest
    , public ::testing::WithParamInterface<std::tuple<bool, bool>>
{ };

TEST_P(TCompanionResourceStopTest, StopDetachesRevisionPreparation)
{
    auto [backgroundPreparation, uncancelablePreparation] = GetParam();
    auto client = New<TFakeCompanionClient>();
    auto resource = New<TDelayedCompanionResource>(
        CreateResourceContext(),
        CreateDynamicResourceContext(42),
        client);
    if (backgroundPreparation) {
        NConcurrency::WaitFor(resource->Load({})).ThrowOnError();
    }
    resource->SetDelayPreparation(true);
    resource->SetUncancelablePreparation(uncancelablePreparation);
    auto load = OKFuture;
    if (backgroundPreparation) {
        resource->Reconfigure(CreateDynamicResourceContext(43, CreateResourceRevision(7)));
    } else {
        load = resource->Load({});
    }
    WaitForPredicate([&] {
        return resource->GetPendingPreparationCount() == 1;
    });
    auto preparation = resource->GetPreparationPromise(0);
    auto destroyed = resource->GetDestroyedFuture();
    resource->GetCancelableContext()->Cancel(TError(NYT::EErrorCode::Canceled, "Resource instance stopped"));
    resource->GetCancelableContext()->Cancel(TError(NYT::EErrorCode::Canceled, "Resource instance stopped"));
    resource->Reconfigure(CreateDynamicResourceContext(44, CreateResourceRevision(8)));
    auto weakResource = MakeWeak(resource);
    resource.Reset();
    EXPECT_TRUE(NConcurrency::WaitFor(destroyed.WithTimeout(TDuration::Seconds(1))).IsOK());
    EXPECT_FALSE(preparation.IsCanceled());
    if (!backgroundPreparation) {
        EXPECT_FALSE(NConcurrency::WaitFor(load.WithTimeout(TDuration::Seconds(1))).IsOK());
    }
    // Keep failure cleanup finite even if cancellation did not release the waiter.
    if (auto retained = weakResource.Lock()) {
        retained->FailPreparation(0, TError("Test cleanup"));
    }
    WaitForPredicate([&] {
        return client->GetCommandCount(ECompanionResourceCommand::Unload) == 1;
    });
    EXPECT_EQ(client->GetCommandCount(ECompanionResourceCommand::Init), backgroundPreparation ? 1 : 0);
}

INSTANTIATE_TEST_SUITE_P(
    Preparation,
    TCompanionResourceStopTest,
    ::testing::Combine(::testing::Bool(), ::testing::Bool()));

TEST_F(TCompanionResourceTest, StopBeforeLoadDoesNotInitializeCompanion)
{
    auto client = New<TFakeCompanionClient>();
    auto resource = New<TTestCompanionResource>(
        CreateResourceContext(),
        CreateDynamicResourceContext(42),
        client);
    resource->GetCancelableContext()->Cancel(TError(NYT::EErrorCode::Canceled, "Resource instance stopped"));
    EXPECT_FALSE(NConcurrency::WaitFor(resource->Load({}).WithTimeout(TDuration::Seconds(1))).IsOK());
    EXPECT_EQ(client->GetCommandCount(ECompanionResourceCommand::Init), 0);
    EXPECT_THROW_WITH_SUBSTRING(resource->GetReference(), "no applied publication state");
}

TEST_F(TCompanionResourceTest, ObsoletePreparationDoesNotPublish)
{
    auto client = New<TFakeCompanionClient>();
    auto resource = New<TDelayedCompanionResource>(
        CreateResourceContext(),
        CreateDynamicResourceContext(42),
        client);
    NConcurrency::WaitFor(resource->Load({})).ThrowOnError();
    resource->SetDelayPreparation(true);
    std::atomic<int> stateChangeCount = 0;
    resource->SubscribeCompanionStateChanged(BIND([&] {
        ++stateChangeCount;
    }));

    resource->Reconfigure(CreateDynamicResourceContext(
        43,
        CreateResourceRevision(1)));
    WaitForPredicate([&] {
        return resource->GetPendingPreparationCount() == 1;
    });
    resource->Reconfigure(CreateDynamicResourceContext(
        44,
        CreateResourceRevision(2)));
    WaitForPredicate([&] {
        return resource->GetPendingPreparationCount() == 2;
    });

    resource->CompletePreparation(0, CreateResourceRevision(1, "/tmp/obsolete"));
    NConcurrency::TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(10));
    EXPECT_EQ(1, client->GetCommandCount(ECompanionResourceCommand::Init));
    EXPECT_EQ(0, stateChangeCount.load());

    resource->CompletePreparation(1, CreateResourceRevision(2, "/tmp/current"));
    WaitForPredicate([&] {
        return client->GetCommandCount(ECompanionResourceCommand::Init) >= 2;
    });
    auto argument = ConvertTo<TInitResourceCommandArg>(client->GetCalls().back().Argument);
    EXPECT_EQ(1u, argument.ConfigurationGeneration);
    ASSERT_TRUE(argument.ResourceRevision);
    EXPECT_EQ(2, argument.ResourceRevision->RevisionId);
    EXPECT_EQ(1, stateChangeCount.load());
}

TEST_F(TCompanionResourceTest, FailedPublicationDoesNotAdvanceAppliedRevision)
{
    auto client = New<TFakeCompanionClient>(std::vector{
        ECompanionResourceExecuteStatus::Ok,
        ECompanionResourceExecuteStatus::Error,
    });
    auto resource = New<TDelayedCompanionResource>(
        CreateResourceContext(),
        CreateDynamicResourceContext(42),
        client);
    NConcurrency::WaitFor(resource->Load({})).ThrowOnError();
    resource->SetDelayPreparation(true);
    std::atomic<int> stateChangeCount = 0;
    resource->SubscribeCompanionStateChanged(BIND([&] {
        ++stateChangeCount;
    }));

    resource->Reconfigure(CreateDynamicResourceContext(
        43,
        CreateResourceRevision(8)));
    WaitForPredicate([&] {
        return resource->GetPendingPreparationCount() == 1;
    });
    resource->CompletePreparation(0, CreateResourceRevision(8, "/tmp/prepared"));
    WaitForPredicate([&] {
        return client->GetCommandCount(ECompanionResourceCommand::Init) >= 2;
    });

    auto state = resource->GetRevisionState();
    EXPECT_FALSE(state.AppliedRevisionId);
    EXPECT_EQ(8, state.TargetRevisionId);
    EXPECT_EQ(0u, resource->GetReference().ConfigurationGeneration);
    EXPECT_EQ(0, stateChangeCount.load());
    auto argument = ConvertTo<TInitResourceCommandArg>(client->GetCalls().back().Argument);
    EXPECT_EQ(1u, argument.ConfigurationGeneration);
}

TEST_F(TCompanionResourceTest, OverlappingPublicationsExposeOnlyCompletedGeneration)
{
    auto client = New<TFakeCompanionClient>();
    auto firstResponse = client->DeferResponse(1);
    auto secondResponse = client->DeferResponse(2);
    auto resource = New<TDelayedCompanionResource>(
        CreateResourceContext(),
        CreateDynamicResourceContext(42),
        client);
    NConcurrency::WaitFor(resource->Load({})).ThrowOnError();
    resource->SetDelayPreparation(true);

    TSpinLock signalLock;
    std::vector<ui64> signaledGenerations;
    resource->SubscribeCompanionStateChanged(BIND([&] {
        auto generation = resource->GetReference().ConfigurationGeneration;
        auto guard = Guard(signalLock);
        signaledGenerations.push_back(generation);
    }));

    resource->Reconfigure(CreateDynamicResourceContext(
        43,
        CreateResourceRevision(1)));
    WaitForPredicate([&] {
        return resource->GetPendingPreparationCount() == 1;
    });
    resource->CompletePreparation(0, CreateResourceRevision(1, "/tmp/first"));
    WaitForPredicate([&] {
        return client->GetCommandCount(ECompanionResourceCommand::Init) == 2;
    });

    resource->Reconfigure(CreateDynamicResourceContext(
        44,
        CreateResourceRevision(2)));
    WaitForPredicate([&] {
        return resource->GetPendingPreparationCount() == 2;
    });
    resource->CompletePreparation(1, CreateResourceRevision(2, "/tmp/second"));
    WaitForPredicate([&] {
        return client->GetCommandCount(ECompanionResourceCommand::Init) == 3;
    });

    auto response = New<TCompanionResourceExecuteResponse>();
    response->Status = ECompanionResourceExecuteStatus::Ok;
    firstResponse.Set(response);
    WaitForPredicate([&] {
        auto guard = Guard(signalLock);
        return signaledGenerations.size() == 1;
    });
    EXPECT_EQ(1u, resource->GetReference().ConfigurationGeneration);

    response = New<TCompanionResourceExecuteResponse>();
    response->Status = ECompanionResourceExecuteStatus::Ok;
    secondResponse.Set(response);
    WaitForPredicate([&] {
        auto guard = Guard(signalLock);
        return signaledGenerations.size() == 2;
    });
    EXPECT_EQ(2u, resource->GetReference().ConfigurationGeneration);

    auto guard = Guard(signalLock);
    EXPECT_EQ((std::vector<ui64>{1, 2}), signaledGenerations);
}

TEST_F(TCompanionResourceTest, FailedPreparationRetriesWithoutPublishingStaleState)
{
    auto client = New<TFakeCompanionClient>();
    auto resource = New<TDelayedCompanionResource>(
        CreateResourceContext(/*keepAliveInterval*/ "10ms"),
        CreateDynamicResourceContext(42),
        client);
    NConcurrency::WaitFor(resource->Load({})).ThrowOnError();
    resource->SetDelayPreparation(true);

    resource->Reconfigure(CreateDynamicResourceContext(
        43,
        CreateResourceRevision(9)));
    WaitForPredicate([&] {
        return resource->GetPendingPreparationCount() == 1;
    });
    resource->FailPreparation(0, TError("preparation failed"));
    WaitForPredicate([&] {
        return resource->GetPendingPreparationCount() == 2;
    });

    EXPECT_EQ(1, client->GetCommandCount(ECompanionResourceCommand::Init));
    auto state = resource->GetRevisionState();
    EXPECT_FALSE(state.AppliedRevisionId);
    EXPECT_EQ(9, state.TargetRevisionId);

    resource->CompletePreparation(1, CreateResourceRevision(9, "/tmp/prepared"));
    WaitForPredicate([&] {
        return client->GetCommandCount(ECompanionResourceCommand::Init) >= 2;
    });
    state = resource->GetRevisionState();
    EXPECT_EQ(9, state.AppliedRevisionId);
}

TEST_F(TCompanionResourceTest, ReconfigureDuringInitialPreparationIsNotLost)
{
    auto client = New<TFakeCompanionClient>();
    auto resource = New<TDelayedCompanionResource>(
        CreateResourceContext(),
        CreateDynamicResourceContext(42),
        client);
    resource->SetDelayPreparation(true);

    auto loadFuture = resource->Load({});
    WaitForPredicate([&] {
        return resource->GetPendingPreparationCount() == 1;
    });
    resource->Reconfigure(CreateDynamicResourceContext(
        43,
        CreateResourceRevision(10)));
    resource->CompletePreparation(0, nullptr);
    NConcurrency::WaitFor(loadFuture).ThrowOnError();

    WaitForPredicate([&] {
        return resource->GetPendingPreparationCount() == 2;
    });
    resource->CompletePreparation(1, CreateResourceRevision(10, "/tmp/prepared"));
    WaitForPredicate([&] {
        return client->GetCommandCount(ECompanionResourceCommand::Init) >= 2;
    });

    auto argument = ConvertTo<TInitResourceCommandArg>(client->GetCalls().back().Argument);
    EXPECT_EQ(43, argument.DynamicSpec->Parameters->GetChildValueOrThrow<i64>("threshold"));
    ASSERT_TRUE(argument.ResourceRevision);
    EXPECT_EQ(10, argument.ResourceRevision->RevisionId);
}

TEST_F(TCompanionResourceTest, KeepAliveSendsIdempotentInit)
{
    auto client = New<TFakeCompanionClient>();
    auto resource = New<TTestCompanionResource>(
        CreateResourceContext(/*keepAliveInterval*/ "10ms"),
        CreateDynamicResourceContext(42),
        client);
    NConcurrency::WaitFor(resource->Load({})).ThrowOnError();

    WaitForPredicate([&] {
        return client->GetCommandCount(ECompanionResourceCommand::Init) >= 3;
    });
}

TEST_F(TCompanionResourceTest, KeepAliveStopsAfterStaleIncarnation)
{
    auto client = New<TFakeCompanionClient>(std::vector{
        ECompanionResourceExecuteStatus::Ok,
        ECompanionResourceExecuteStatus::StaleResourceIncarnation,
    });
    auto resource = New<TTestCompanionResource>(
        CreateResourceContext(/*keepAliveInterval*/ "10ms"),
        CreateDynamicResourceContext(42),
        client);
    NConcurrency::WaitFor(resource->Load({})).ThrowOnError();

    WaitForPredicate([&] {
        return client->GetCommandCount(ECompanionResourceCommand::Init) == 2;
    });
    NConcurrency::TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(50));
    EXPECT_EQ(2, client->GetCommandCount(ECompanionResourceCommand::Init));
}

TEST_F(TCompanionResourceTest, KeepAliveReplaysPreparedRevisionAndGeneration)
{
    auto client = New<TFakeCompanionClient>();
    auto resource = New<TTestCompanionResource>(
        CreateResourceContext(/*keepAliveInterval*/ "10ms"),
        CreateDynamicResourceContext(
            42,
            CreateResourceRevision(3, "/tmp/prepared")),
        client);
    NConcurrency::WaitFor(resource->Load({})).ThrowOnError();

    WaitForPredicate([&] {
        return client->GetCommandCount(ECompanionResourceCommand::Init) >= 3;
    });
    for (const auto& call : client->GetCalls()) {
        if (call.Command != ECompanionResourceCommand::Init) {
            continue;
        }
        auto argument = ConvertTo<TInitResourceCommandArg>(call.Argument);
        EXPECT_EQ(0u, argument.ConfigurationGeneration);
        ASSERT_TRUE(argument.ResourceRevision);
        EXPECT_EQ(3, argument.ResourceRevision->RevisionId);
    }
}

TEST_F(TCompanionResourceTest, DestructorSendsBestEffortUnload)
{
    auto client = New<TFakeCompanionClient>();
    auto context = CreateResourceContext();
    context->ResourceIncarnationGeneration = 7;
    auto resource = CreateLoadedResource(client, context);

    resource.Reset();

    WaitForPredicate([&] {
        return client->GetCommandCount(ECompanionResourceCommand::Unload) >= 1;
    });
    auto calls = client->GetCalls();
    const auto& unloadCall = calls.back();
    EXPECT_EQ(TResourceId("my_resource"), unloadCall.ResourceId);
    auto argument = ConvertTo<IMapNodePtr>(unloadCall.Argument);
    EXPECT_EQ(context->ResourceInstanceId, argument->GetChildValueOrThrow<TResourceInstanceId>("incarnation_id"));
    EXPECT_EQ(context->ResourceIncarnationGeneration, argument->GetChildValueOrThrow<ui64>("incarnation_generation"));
}

TEST_F(TCompanionResourceTest, DestructorUnloadsEveryInitializedCompanionProcess)
{
    auto primaryClient = New<TFakeCompanionClient>();
    auto firstComputationClient = New<TFakeCompanionClient>();
    auto secondComputationClient = New<TFakeCompanionClient>();
    auto resource = CreateLoadedResource(primaryClient);

    resource->InitInCompanion(firstComputationClient, 101);
    resource->InitInCompanion(secondComputationClient, 102);
    resource.Reset();

    WaitForPredicate([&] {
        return primaryClient->GetCommandCount(ECompanionResourceCommand::Unload) >= 1 &&
            firstComputationClient->GetCommandCount(ECompanionResourceCommand::Unload) >= 1 &&
            secondComputationClient->GetCommandCount(ECompanionResourceCommand::Unload) >= 1;
    });
}

TEST_F(TCompanionResourceTest, InitInCompanionUsesProvidedClient)
{
    auto loadClient = New<TFakeCompanionClient>();
    auto resource = CreateLoadedResource(loadClient);

    // The computation shim initializes the resource through its own channel.
    auto shimClient = New<TFakeCompanionClient>();
    resource->InitInCompanion(shimClient);

    ASSERT_EQ(1u, shimClient->GetCalls().size());
    EXPECT_EQ(ECompanionResourceCommand::Init, shimClient->GetCalls()[0].Command);
    EXPECT_EQ(1, loadClient->GetCommandCount(ECompanionResourceCommand::Init));
}

TEST_F(TCompanionResourceTest, KeepsExactInstanceAfterResourceManagerReplacement)
{
    auto manager = New<TSwitchingResourceManager>();
    auto client = New<TFakeCompanionClient>();

    auto staleContext = CreateResourceContext();
    staleContext->ResourceManager = MakeWeak(manager.Get());
    auto stale = New<TTestCompanionResource>(
        staleContext,
        CreateDynamicResourceContext(1),
        client);
    NConcurrency::WaitFor(stale->Load({}))
        .ThrowOnError();
    auto parent = LoadResource(client, TResourceId("parent"), {stale});

    auto currentContext = CreateResourceContext();
    currentContext->ResourceManager = MakeWeak(manager.Get());
    auto current = New<TTestCompanionResource>(
        currentContext,
        CreateDynamicResourceContext(2),
        client);
    NConcurrency::WaitFor(current->Load({}))
        .ThrowOnError();
    manager->Set(currentContext->ResourceId, current);

    stale->Reconfigure(CreateDynamicResourceContext(3));
    WaitForPredicate([&] {
        return parent->GetReference().ConfigurationGeneration == 1;
    });
    auto graph = parent->GetCompanionResourceGraph();
    ASSERT_EQ(2u, graph.size());
    EXPECT_EQ(stale, graph.front());
    auto argument = ConvertTo<TInitResourceCommandArg>(client->GetCalls().back().Argument);
    ASSERT_EQ(1u, argument.Dependencies.size());
    EXPECT_EQ(staleContext->ResourceInstanceId, argument.Dependencies.front().IncarnationId);
}

TEST_F(TCompanionResourceTest, KeepsDependencyAliveAfterAssignmentRemoval)
{
    auto client = New<TFakeCompanionClient>();
    auto dependency = New<TTestCompanionResource>(
        CreateResourceContext("60s", "1ms", TResourceId("dependency")),
        CreateDynamicResourceContext(1),
        client);
    NConcurrency::WaitFor(dependency->Load({})).ThrowOnError();
    auto weakDependency = MakeWeak(dependency);
    auto dependencyReference = dependency->GetReference();
    auto parent = New<TTestCompanionResource>(
        CreateResourceContext(
            "60s",
            "1ms",
            TResourceId("parent"),
            std::pair(TResourceId("dependency"), TResourceId("Dictionary"))),
        CreateDynamicResourceContext(2),
        client);
    NConcurrency::WaitFor(parent->Load({{TResourceId("Dictionary"), dependency}})).ThrowOnError();
    dependency.Reset();
    EXPECT_FALSE(weakDependency.IsExpired());
    auto graph = parent->GetCompanionResourceGraph();
    ASSERT_EQ(2u, graph.size());
    EXPECT_EQ(dependencyReference.IncarnationId, graph.front()->GetReference().IncarnationId);
}

TEST_F(TCompanionResourceTest, LeafChangeAdvancesEveryDependentGeneration)
{
    auto client = New<TFakeCompanionClient>();
    auto leaf = LoadResource(client, TResourceId("leaf"));
    auto middle = LoadResource(client, TResourceId("middle"), {leaf});
    auto root = LoadResource(client, TResourceId("root"), {middle});
    middle->SetDelayPreparation(true);
    root->SetDelayPreparation(true);
    auto original = root->GetCompanionResourceReferences();

    leaf->Reconfigure(CreateDynamicResourceContext(2));
    WaitForPredicate([&] {
        return root->GetReference().ConfigurationGeneration == 1;
    });

    auto updated = root->GetCompanionResourceReferences();
    ASSERT_EQ(3u, updated.size());
    ASSERT_EQ(original.size(), updated.size());
    for (int index = 0; index < std::ssize(updated); ++index) {
        EXPECT_EQ(original[index].IncarnationId, updated[index].IncarnationId);
        EXPECT_EQ(1u, updated[index].ConfigurationGeneration);
    }
    EXPECT_EQ(0u, middle->GetPendingPreparationCount());
    EXPECT_EQ(0u, root->GetPendingPreparationCount());

    auto replay = New<TFakeCompanionClient>();
    root->InitInCompanion(replay);
    root->InitInCompanion(replay);
    auto calls = replay->GetCalls();
    ASSERT_EQ(6u, calls.size());
    for (int index = 0; index < std::ssize(calls); ++index) {
        auto argument = ConvertTo<TInitResourceCommandArg>(calls[index].Argument);
        EXPECT_EQ(1u, argument.ConfigurationGeneration);
        if (index % 3 != 0) {
            ASSERT_EQ(1u, argument.Dependencies.size());
            EXPECT_EQ(1u, argument.Dependencies.front().ConfigurationGeneration);
            EXPECT_EQ(calls[index - 1].ResourceId, argument.Dependencies.front().ResourceId);
        }
    }
}

TEST_F(TCompanionResourceTest, DiamondWaitsForBothBranchesAndReplaysOneSnapshot)
{
    auto leaf = LoadResource(New<TFakeCompanionClient>(), TResourceId("leaf"));
    auto left = LoadResource(New<TFakeCompanionClient>(), TResourceId("left"), {leaf});
    auto rightClient = New<TFakeCompanionClient>();
    auto right = LoadResource(rightClient, TResourceId("right"), {leaf});
    auto rootClient = New<TFakeCompanionClient>();
    auto root = LoadResource(rootClient, TResourceId("root"), {left, right});
    auto snapshot = TCompanionResource::CaptureGraph({left, root});

    // Hold the right branch's init after its leaf has already advanced.
    auto pending = rightClient->DeferResponse(3);
    leaf->Reconfigure(CreateDynamicResourceContext(2));
    WaitForPredicate([&] {
        return left->GetReference().ConfigurationGeneration == 1 && rightClient->GetCalls().size() == 4;
    });
    EXPECT_EQ(0u, root->GetReference().ConfigurationGeneration);
    EXPECT_THROW_WITH_SUBSTRING(
        root->GetCompanionResourceReferences(),
        "Companion resource right has an inconsistent generation for dependency leaf: expected 0, actual 1");

    auto response = New<TCompanionResourceExecuteResponse>();
    response->Status = ECompanionResourceExecuteStatus::Ok;
    pending.Set(response);
    WaitForPredicate([&] {
        return root->GetReference().ConfigurationGeneration > 0;
    });
    auto calls = rootClient->GetCalls();
    ASSERT_EQ(8u, calls.size());
    auto argument = ConvertTo<TInitResourceCommandArg>(calls.back().Argument);
    ASSERT_EQ(2u, argument.Dependencies.size());
    EXPECT_EQ(left->GetReference(TResourceId("left_alias")), argument.Dependencies[0]);
    EXPECT_EQ(right->GetReference(TResourceId("right_alias")), argument.Dependencies[1]);

    // A channel replay already in progress must use the generations captured for job info.
    auto replay = New<TFakeCompanionClient>();
    snapshot.InitInCompanion(replay, std::nullopt);
    auto references = snapshot.GetReferences({{root->GetContext()->ResourceInstanceId, TResourceId("view")}});
    ASSERT_EQ(4u, references.size());
    ASSERT_TRUE(references.back().Alias);
    EXPECT_EQ(TResourceId("view"), *references.back().Alias);
    calls = replay->GetCalls();
    ASSERT_EQ(references.size(), calls.size());
    for (int index = 0; index < std::ssize(calls); ++index) {
        auto init = ConvertTo<TInitResourceCommandArg>(calls[index].Argument);
        EXPECT_EQ(references[index].IncarnationId, init.IncarnationId);
        EXPECT_EQ(0u, references[index].ConfigurationGeneration);
        EXPECT_EQ(0u, init.ConfigurationGeneration);
        for (const auto& dependency : init.Dependencies) {
            EXPECT_EQ(0u, dependency.ConfigurationGeneration);
        }
    }
}

TEST_F(TCompanionResourceTest, OnlySubscribedJobReceivesResourceUpdates)
{
    auto resource = LoadResource(New<TFakeCompanionClient>(), TResourceId("resource"));
    auto onceClient = New<TFakeCompanionClient>();
    auto once = CreateJob(onceClient, resource);
    auto subscribedClient = New<TFakeCompanionClient>();
    auto subscribed = CreateJob(subscribedClient, resource);
    NConcurrency::WaitFor(BIND([once, subscribed] {
        once->PutRequiredCompanionResourcesToCompanion();
        subscribed->PutRequiredCompanionResourcesToCompanionWithReconfigure();
    }).AsyncVia(ActionQueue_->GetInvoker())
            .Run())
        .ThrowOnError();
    EXPECT_EQ(1, onceClient->GetCommandCount(ECompanionResourceCommand::Init));
    EXPECT_EQ(1, subscribedClient->GetCommandCount(ECompanionResourceCommand::Init));

    resource->Reconfigure(CreateDynamicResourceContext(2));
    WaitForPredicate([&] {
        return !subscribedClient->GetJobs().empty();
    });
    // Let all notifications from the same publication run on the shared queue.
    NConcurrency::WaitFor(BIND([onceClient] {
        EXPECT_EQ(1, onceClient->GetCommandCount(ECompanionResourceCommand::Init));
        EXPECT_TRUE(onceClient->GetJobs().empty());
    }).AsyncVia(ActionQueue_->GetInvoker())
            .Run())
        .ThrowOnError();
    EXPECT_EQ(2, subscribedClient->GetCommandCount(ECompanionResourceCommand::Init));
    EXPECT_THAT(subscribedClient->GetJobs().front()->CompanionResources,
        testing::ElementsAre(resource->GetReference(TResourceId("view"))));
}

TEST_F(TCompanionResourceTest, DelayedResourceCallbackUsesLatestJobParameters)
{
    auto leaf = LoadResource(New<TFakeCompanionClient>(), TResourceId("leaf"));
    auto client = New<TFakeCompanionClient>();
    auto job = CreateJob(client, leaf);
    auto invoker = ActionQueue_->GetInvoker();
    NConcurrency::WaitFor(BIND([job] {
        job->PutJobInfoToCompanionWithReconfigure();
    }).AsyncVia(invoker)
            .Run())
        .ThrowOnError();

    // Let the resource callback reach the job channel, then reconfigure the job
    // on the same invoker while that callback is suspended inside INIT.
    auto pending = client->DeferResponse(1);
    leaf->Reconfigure(CreateDynamicResourceContext(2));
    WaitForPredicate([&] {
        return client->GetCalls().size() == 2;
    });
    auto updated = CreateJobConfig();
    updated->DynamicComputationSpec->MaxRowsPerBatch = TSize(123);
    NConcurrency::WaitFor(BIND([job, updated] {
        job->Reconfigure(updated);
        job->ApplyPendingStates();
    }).AsyncVia(invoker)
            .Run())
        .ThrowOnError();
    ASSERT_EQ(2u, client->GetJobs().size());
    auto response = New<TCompanionResourceExecuteResponse>();
    response->Status = ECompanionResourceExecuteStatus::Ok;
    pending.Set(response);
    WaitForPredicate([&] {
        return client->GetJobs().size() == 3;
    });
    NConcurrency::WaitFor(BIND([job] {
        job->ProcessBatch();
    }).AsyncVia(invoker)
            .Run())
        .ThrowOnError();
    auto jobs = client->GetJobs();
    EXPECT_EQ(updated->DynamicComputationSpec, jobs[1]->DynamicComputationSpec);
    EXPECT_EQ(updated->DynamicComputationSpec, jobs[2]->DynamicComputationSpec);
    EXPECT_EQ(jobs[1]->CompanionResources, jobs[2]->CompanionResources);
    EXPECT_FALSE(client->GetLastBatch()->SendJobInfo);
}

TEST_F(TCompanionResourceTest, BatchReferencesMatchInFlightJobChannelInit)
{
    auto leaf = LoadResource(New<TFakeCompanionClient>(), TResourceId("leaf"));
    auto left = LoadResource(New<TFakeCompanionClient>(), TResourceId("left"), {leaf});
    auto right = LoadResource(New<TFakeCompanionClient>(), TResourceId("right"), {leaf});
    auto root = LoadResource(New<TFakeCompanionClient>(), TResourceId("root"), {left, right});
    auto client = New<TFakeCompanionClient>();
    auto job = CreateJob(client, root);
    auto pending = client->DeferResponse(3);
    auto futureBatch = BIND([job] {
        job->ProcessBatch();
    }).AsyncVia(ActionQueue_->GetInvoker())
        .Run();
    WaitForPredicate([&] {
        return client->GetCalls().size() == 4;
    });
    auto replay = client->GetCalls();
    leaf->Reconfigure(CreateDynamicResourceContext(2));
    WaitForPredicate([&] {
        return root->GetReference().ConfigurationGeneration > 0;
    });
    auto response = New<TCompanionResourceExecuteResponse>();
    response->Status = ECompanionResourceExecuteStatus::Ok;
    pending.Set(response);
    NConcurrency::WaitFor(futureBatch)
        .ThrowOnError();

    auto request = client->GetLastBatch();
    EXPECT_TRUE(request->SendJobInfo);
    ASSERT_EQ(replay.size(), request->CompanionResources.size());
    for (const auto& call : replay) {
        auto init = ConvertTo<TInitResourceCommandArg>(call.Argument);
        auto it = std::ranges::find(request->CompanionResources, call.ResourceId, &TCompanionResourceInstanceReference::ResourceId);
        ASSERT_NE(request->CompanionResources.end(), it);
        EXPECT_EQ(init.IncarnationId, it->IncarnationId);
        EXPECT_EQ(init.ConfigurationGeneration, it->ConfigurationGeneration);
        EXPECT_EQ(call.ResourceId == TResourceId("root"), it->Alias.has_value());
    }
}

TEST_F(TCompanionResourceTest, BatchRecoversDuringRevisionSwitch)
{
    class TSwitchingClient
        : public TFakeCompanionClient
    {
    public:
        using TFakeCompanionClient::TFakeCompanionClient;

        std::vector<ui64> BatchGenerations;

        TCompanionResponsePtr DoProcessWithCompanionSync(
            const TCompanionProcessRequestPtr& request,
            const IExternalPerformanceMetricsReporterPtr& reporter) override
        {
            auto generation = request->CompanionResources.at(0).ConfigurationGeneration;
            BatchGenerations.push_back(generation);
            if (generation == 0) {
                auto response = New<TCompanionResponse>();
                response->Status = ECompanionResponseStatus::ResourceNotInitialized;
                return response;
            }
            return TFakeCompanionClient::DoProcessWithCompanionSync(request, reporter);
        }
    };

    const std::vector initStatuses{
        ECompanionResourceExecuteStatus::Ok,
        ECompanionResourceExecuteStatus::ResourceNotInitialized,
    };
    auto primary = New<TFakeCompanionClient>(initStatuses);
    auto switchRetry = primary->DeferResponse(2);
    auto resource = LoadResource(primary, TResourceId("resource"));
    auto client = New<TSwitchingClient>(initStatuses);
    auto job = CreateJob(client, resource);
    auto invoker = ActionQueue_->GetInvoker();
    NConcurrency::WaitFor(BIND([job] {
        job->PutJobInfoToCompanionWithReconfigure();
    }).AsyncVia(invoker)
            .Run())
        .ThrowOnError();

    resource->Reconfigure(CreateDynamicResourceContext(2, CreateResourceRevision(12)));
    WaitForPredicate([&] {
        return primary->GetCalls().size() >= 2;
    });
    // The first healing INIT fails while the primary is still switching.
    auto staleRetry = client->DeferResponse(2);
    auto futureBatch = BIND([job] {
        job->ProcessBatch();
    }).AsyncVia(invoker)
        .Run();
    WaitForPredicate([&] {
        return client->GetCalls().size() == 3 || futureBatch.IsSet();
    });
    ASSERT_FALSE(futureBatch.IsSet());
    EXPECT_EQ(0u, ConvertTo<TInitResourceCommandArg>(client->GetCalls()[2].Argument).ConfigurationGeneration);

    // Let the primary accept the new generation before delivering the stale INIT rejection.
    CompleteDeferredInit(switchRetry, ECompanionResourceExecuteStatus::Ok);
    WaitForPredicate([&] {
        return resource->GetRevisionState().AppliedRevisionId == 12;
    });
    auto publications = primary->GetCalls();
    ASSERT_EQ(3u, publications.size());
    EXPECT_EQ(publications[1].Argument, publications[2].Argument);
    CompleteDeferredInit(staleRetry, ECompanionResourceExecuteStatus::ResourceNotInitialized);
    NConcurrency::WaitFor(futureBatch.WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    EXPECT_THAT(client->BatchGenerations, testing::ElementsAre(0u, 1u));
    auto request = client->GetLastBatch();
    ASSERT_TRUE(request);
    EXPECT_EQ(client->GetJobs().front()->JobId, request->JobId);
    EXPECT_TRUE(request->SendJobInfo);
    EXPECT_EQ(resource->GetReference(TResourceId("view")), request->CompanionResources.at(0));
}

TEST_F(TCompanionResourceTest, JobInitTracksRetriesPerResourceAcrossReplays)
{
    auto load = [this] (const TResourceId& resourceId, int retryCount) {
        auto resource = New<TTestCompanionResource>(
            CreateResourceContext(/*keepAliveInterval*/ "60s", /*initMinBackoff*/ "1ms", resourceId, std::nullopt, retryCount),
            CreateDynamicResourceContext(1),
            New<TFakeCompanionClient>());
        NConcurrency::WaitFor(resource->Load({}))
            .ThrowOnError();
        return resource;
    };
    auto first = load(TResourceId("first"), /*retryCount*/ 1);
    auto second = load(TResourceId("second"), /*retryCount*/ 5);
    auto root = LoadResource(New<TFakeCompanionClient>(), TResourceId("root"), {first, second});
    constexpr auto Retry = ECompanionResourceExecuteStatus::ResourceNotInitialized;
    constexpr auto Ok = ECompanionResourceExecuteStatus::Ok;

    // The second resource still has its own budget after the first spends its only retry.
    auto client = New<TFakeCompanionClient>(std::vector{Retry, Ok, Retry, Ok, Retry});
    auto job = CreateJob(client, root);
    NConcurrency::WaitFor(BIND([job] {
        job->ProcessBatch();
    }).AsyncVia(ActionQueue_->GetInvoker())
            .Run())
        .ThrowOnError();
    ASSERT_TRUE(client->GetLastBatch());
    EXPECT_EQ(3u, client->GetLastBatch()->CompanionResources.size());
    EXPECT_EQ(8, client->GetCommandCount(ECompanionResourceCommand::Init));

    // A replay for the second resource must not replenish the first one's budget.
    auto failingClient = New<TFakeCompanionClient>(std::vector{Retry, Ok, Retry, Retry});
    auto failingJob = CreateJob(failingClient, root);
    auto result = NConcurrency::WaitFor(BIND([failingJob] {
        failingJob->ProcessBatch();
    }).AsyncVia(ActionQueue_->GetInvoker())
            .Run());
    EXPECT_FALSE(result.IsOK());
    EXPECT_EQ(4, failingClient->GetCommandCount(ECompanionResourceCommand::Init));
    EXPECT_FALSE(failingClient->GetLastBatch());
}

TEST_F(TCompanionResourceTest, JobInitStopsAfterBackoffExhaustion)
{
    auto resource = CreateLoadedResource(New<TFakeCompanionClient>());
    auto client = New<TFakeCompanionClient>(std::vector(5, ECompanionResourceExecuteStatus::ResourceNotInitialized));
    auto job = CreateJob(client, resource);
    auto futureBatch = BIND([job] {
        job->ProcessBatch();
    }).AsyncVia(ActionQueue_->GetInvoker())
        .Run();
    auto result = NConcurrency::WaitFor(futureBatch.WithTimeout(TDuration::Seconds(5)));
    EXPECT_FALSE(result.IsOK());
    EXPECT_THAT(result.GetMessage(), testing::HasSubstr("Companion resource command failed"));
    EXPECT_EQ(4, client->GetCommandCount(ECompanionResourceCommand::Init));
    EXPECT_FALSE(client->GetLastBatch());
}

TEST_F(TCompanionResourceTest, JobCancellationInterruptsInitBackoff)
{
    auto resource = New<TTestCompanionResource>(
        CreateResourceContext(/*keepAliveInterval*/ "60s", /*initMinBackoff*/ "30s"),
        CreateDynamicResourceContext(1),
        New<TFakeCompanionClient>());
    NConcurrency::WaitFor(resource->Load({}))
        .ThrowOnError();
    auto client = New<TFakeCompanionClient>();
    auto pending = client->DeferResponse(0);
    auto job = CreateJob(client, resource);
    auto futureBatch = BIND([job] {
        job->ProcessBatch();
    }).AsyncVia(ActionQueue_->GetInvoker())
        .Run();
    WaitForPredicate([&] {
        return client->GetCalls().size() == 1;
    });
    CompleteDeferredInit(pending, ECompanionResourceExecuteStatus::ResourceNotInitialized);
    ASSERT_FALSE(futureBatch.IsSet());
    futureBatch.Cancel(TError(NYT::EErrorCode::Canceled, "Job canceled"));
    EXPECT_TRUE(NConcurrency::WaitFor(futureBatch.WithTimeout(TDuration::Seconds(2))).FindMatching(NYT::EErrorCode::Canceled));
    EXPECT_EQ(1, client->GetCommandCount(ECompanionResourceCommand::Init));
    EXPECT_FALSE(client->GetLastBatch());
}

TEST_F(TCompanionResourceTest, JobStopCancelsResourceNotificationBackoff)
{
    auto resource = New<TTestCompanionResource>(
        CreateResourceContext(/*keepAliveInterval*/ "60s", /*initMinBackoff*/ "30s"),
        CreateDynamicResourceContext(1),
        New<TFakeCompanionClient>());
    NConcurrency::WaitFor(resource->Load({}))
        .ThrowOnError();
    auto client = New<TFakeCompanionClient>();
    auto jobContext = New<TCancelableContext>();
    auto job = CreateJob(client, resource, jobContext);
    NConcurrency::WaitFor(BIND([job] {
        job->PutJobInfoToCompanionWithReconfigure();
    }).AsyncVia(ActionQueue_->GetInvoker())
            .Run())
        .ThrowOnError();

    auto pending = client->DeferResponse(1);
    resource->Reconfigure(CreateDynamicResourceContext(2));
    WaitForPredicate([&] {
        return client->GetCalls().size() == 2;
    });
    CompleteDeferredInit(pending, ECompanionResourceExecuteStatus::ResourceNotInitialized);

    // Only the notification fiber now keeps the computation alive.
    auto weakJob = MakeWeak(job);
    job.Reset();
    ASSERT_FALSE(weakJob.IsExpired());
    jobContext->Cancel(TError(NYT::EErrorCode::Canceled, "Job stopped"));
    WaitForPredicate([&] {
        return weakJob.IsExpired();
    },
        TWaitForPredicateOptions{
            .IterationCount = 200,
            .Period = TDuration::MilliSeconds(10),
        });
    EXPECT_EQ(2, client->GetCommandCount(ECompanionResourceCommand::Init));
    EXPECT_EQ(1u, client->GetJobs().size());
    EXPECT_FALSE(resource->GetCancelableContext()->IsCanceled());
}

TEST_F(TCompanionResourceTest, WaitingBatchRecoversBeforeDependencyKeepAlive)
{
    auto leaf = LoadResource(New<TFakeCompanionClient>(), TResourceId("leaf"));
    auto middleClient = New<TDependencyRetryClient>();
    auto middle = LoadResource(middleClient, TResourceId("middle"), {leaf}, "60s");
    auto root = LoadResource(New<TFakeCompanionClient>(), TResourceId("root"), {middle});
    auto client = New<TFakeCompanionClient>();
    auto job = CreateJob(client, root);
    auto invoker = ActionQueue_->GetInvoker();
    NConcurrency::WaitFor(BIND([job] {
        job->PutJobInfoToCompanionWithReconfigure();
    }).AsyncVia(invoker)
            .Run())
        .ThrowOnError();
    leaf->Reconfigure(CreateDynamicResourceContext(2));
    WaitForPredicate([&] {
        return middleClient->GetAttempts().size() == 1;
    });
    auto success = New<TCompanionResourceExecuteResponse>();
    success->Status = ECompanionResourceExecuteStatus::Ok;
    middleClient->Retry.Set(success);
    auto futureBatch = BIND([job, invoker, middleClient] {
        // The failure is delivered only once the batch yields waiting for the graph.
        invoker->Invoke(BIND([middleClient] {
            auto failure = New<TCompanionResourceExecuteResponse>();
            failure->Status = ECompanionResourceExecuteStatus::Error;
            middleClient->First.Set(failure);
        }));
        job->ProcessBatch();
    }).AsyncVia(invoker)
        .Run();
    NConcurrency::WaitFor(futureBatch.WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    auto attempts = middleClient->GetAttempts();
    ASSERT_EQ(2u, attempts.size());
    EXPECT_EQ(1u, attempts[0].ConfigurationGeneration);
    EXPECT_EQ(attempts[0].ConfigurationGeneration, attempts[1].ConfigurationGeneration);
    EXPECT_EQ(attempts[0].Dependencies, attempts[1].Dependencies);

    auto request = client->GetLastBatch();
    EXPECT_EQ(client->GetJobs().front()->JobId, request->JobId);
    ASSERT_EQ(3u, request->CompanionResources.size());
    for (const auto& reference : request->CompanionResources) {
        EXPECT_EQ(1u, reference.ConfigurationGeneration);
    }
}

TEST_F(TCompanionResourceTest, DependencyChangeDuringInitialLoadIsNotLost)
{
    auto leaf = LoadResource(New<TFakeCompanionClient>(), TResourceId("leaf"));
    auto client = New<TFakeCompanionClient>();
    auto pending = client->DeferResponse(1);
    auto parent = New<TTestCompanionResource>(
        CreateResourceContext(
            /*keepAliveInterval*/ "60s",
            /*initMinBackoff*/ "1ms",
            TResourceId("parent"),
            std::pair(TResourceId("leaf"), TResourceId("source"))),
        CreateDynamicResourceContext(1),
        client);
    auto futureLoad = parent->Load({{TResourceId("source"), leaf}});
    WaitForPredicate([&] {
        return client->GetCalls().size() == 2;
    });
    leaf->Reconfigure(CreateDynamicResourceContext(2));
    WaitForPredicate([&] {
        return leaf->GetReference().ConfigurationGeneration == 1;
    });
    auto response = New<TCompanionResourceExecuteResponse>();
    response->Status = ECompanionResourceExecuteStatus::Ok;
    pending.Set(response);
    NConcurrency::WaitFor(futureLoad)
        .ThrowOnError();
    EXPECT_EQ(1u, parent->GetReference().ConfigurationGeneration);
    auto argument = ConvertTo<TInitResourceCommandArg>(client->GetCalls().back().Argument);
    ASSERT_EQ(1u, argument.Dependencies.size());
    EXPECT_EQ(leaf->GetReference(TResourceId("source")), argument.Dependencies.front());
}

TEST_F(TCompanionResourceTest, DependencyChangeDuringPreparationPreservesBothUpdates)
{
    auto leaf = LoadResource(New<TFakeCompanionClient>(), TResourceId("leaf"));
    auto client = New<TFakeCompanionClient>();
    auto parent = LoadResource(client, TResourceId("parent"), {leaf});
    parent->SetDelayPreparation(true);
    parent->Reconfigure(CreateDynamicResourceContext(2, CreateResourceRevision(7)));
    WaitForPredicate([&] {
        return parent->GetPendingPreparationCount() == 1;
    });

    leaf->Reconfigure(CreateDynamicResourceContext(2));
    WaitForPredicate([&] {
        return parent->GetReference().ConfigurationGeneration == 1;
    });
    EXPECT_FALSE(parent->GetRevisionState().AppliedRevisionId);
    EXPECT_EQ(7, parent->GetRevisionState().TargetRevisionId);
    auto argument = ConvertTo<TInitResourceCommandArg>(client->GetCalls().back().Argument);
    EXPECT_FALSE(argument.ResourceRevision);
    EXPECT_EQ(1, argument.DynamicSpec->Parameters->GetChildValueOrThrow<i64>("threshold"));

    parent->CompletePreparation(0, CreateResourceRevision(7, "/tmp/prepared"));
    WaitForPredicate([&] {
        return parent->GetReference().ConfigurationGeneration == 2;
    });
    EXPECT_EQ(1u, parent->GetPendingPreparationCount());
    EXPECT_EQ(7, parent->GetRevisionState().AppliedRevisionId);
    argument = ConvertTo<TInitResourceCommandArg>(client->GetCalls().back().Argument);
    ASSERT_EQ(1u, argument.Dependencies.size());
    EXPECT_EQ(leaf->GetReference(TResourceId("leaf_alias")), argument.Dependencies.front());
    EXPECT_EQ(2, argument.DynamicSpec->Parameters->GetChildValueOrThrow<i64>("threshold"));
}

TEST_F(TCompanionResourceTest, LateReplyCannotRollBackDependencyOrPreparedRevision)
{
    auto leaf = LoadResource(New<TFakeCompanionClient>(), TResourceId("leaf"));
    auto client = New<TFakeCompanionClient>();
    auto parent = LoadResource(client, TResourceId("parent"), {leaf});
    // Suspend the old graph at the leaf RPC, before the parent argument is serialized.
    auto pending = client->DeferResponse(2);
    auto lateReply = client->DeferResponse(5);
    parent->Reconfigure(CreateDynamicResourceContext(2, CreateResourceRevision(8)));
    WaitForPredicate([&] {
        return client->GetCalls().size() == 3;
    });
    leaf->Reconfigure(CreateDynamicResourceContext(2));
    WaitForPredicate([&] {
        return parent->GetReference().ConfigurationGeneration == 2;
    });
    auto response = New<TCompanionResourceExecuteResponse>();
    response->Status = ECompanionResourceExecuteStatus::Ok;
    pending.Set(response);
    WaitForPredicate([&] {
        return client->GetCalls().size() == 6;
    });
    CompleteDeferredInit(lateReply, ECompanionResourceExecuteStatus::Ok);

    auto calls = client->GetCalls();
    ASSERT_EQ(6u, calls.size());
    auto current = ConvertTo<TInitResourceCommandArg>(calls[4].Argument);
    auto late = ConvertTo<TInitResourceCommandArg>(calls[5].Argument);
    ASSERT_EQ(1u, current.Dependencies.size());
    ASSERT_EQ(1u, late.Dependencies.size());
    EXPECT_EQ(1u, current.Dependencies.front().ConfigurationGeneration);
    EXPECT_EQ(0u, late.Dependencies.front().ConfigurationGeneration);
    EXPECT_EQ(2u, current.ConfigurationGeneration);
    EXPECT_EQ(1u, late.ConfigurationGeneration);
    ASSERT_TRUE(current.ResourceRevision);
    EXPECT_EQ(8, current.ResourceRevision->RevisionId);
    EXPECT_EQ(8, parent->GetRevisionState().AppliedRevisionId);
    EXPECT_EQ(2u, parent->GetReference().ConfigurationGeneration);
}

TEST_F(TCompanionResourceTest, StopCancelsDependencyUpdateBackoff)
{
    auto leaf = LoadResource(New<TFakeCompanionClient>(), TResourceId("leaf"));
    auto client = New<TDependencyRetryClient>();
    auto middle = New<TTestCompanionResource>(
        CreateResourceContext(/*keepAliveInterval*/ "60s", /*initMinBackoff*/ "30s", TResourceId("middle"), std::pair(TResourceId("leaf"), TResourceId("source"))),
        CreateDynamicResourceContext(1),
        client);
    NConcurrency::WaitFor(middle->Load({{TResourceId("source"), leaf}}))
        .ThrowOnError();
    leaf->Reconfigure(CreateDynamicResourceContext(2));
    WaitForPredicate([&] {
        return client->GetAttempts().size() == 1;
    });
    CompleteDeferredInit(client->First, ECompanionResourceExecuteStatus::Error);

    auto futureDestroyed = middle->GetDestroyedFuture();
    middle->GetCancelableContext()->Cancel(TError(NYT::EErrorCode::Canceled, "Resource instance stopped"));
    middle.Reset();
    NConcurrency::WaitFor(futureDestroyed.WithTimeout(TDuration::Seconds(2)))
        .ThrowOnError();
    EXPECT_EQ(1u, client->GetAttempts().size());
}

TEST_F(TCompanionResourceTest, FailedDependencyPublicationRetriesTheSameGeneration)
{
    auto leaf = LoadResource(New<TFakeCompanionClient>(), TResourceId("leaf"));
    auto client = New<TDependencyRetryClient>();
    auto middle = LoadResource(client, TResourceId("middle"), {leaf}, "10ms");
    // Let at least one generation-zero keep-alive run before updating the leaf.
    WaitForPredicate([&] {
        return client->GetCommandCount(ECompanionResourceCommand::Init) >= 4;
    });
    auto root = LoadResource(New<TFakeCompanionClient>(), TResourceId("root"), {middle});
    middle->SetDelayPreparation(true);
    middle->Reconfigure(CreateDynamicResourceContext(2, CreateResourceRevision(9)));
    WaitForPredicate([&] {
        return middle->GetPendingPreparationCount() == 1;
    });
    auto failure = New<TCompanionResourceExecuteResponse>();
    failure->Status = ECompanionResourceExecuteStatus::Error;
    client->First.Set(failure);
    leaf->Reconfigure(CreateDynamicResourceContext(2));
    WaitForPredicate([&] {
        return client->GetAttempts().size() >= 2;
    });
    EXPECT_EQ(0u, middle->GetReference().ConfigurationGeneration);
    EXPECT_EQ(0u, root->GetReference().ConfigurationGeneration);
    auto response = New<TCompanionResourceExecuteResponse>();
    response->Status = ECompanionResourceExecuteStatus::Ok;
    client->Retry.Set(response);
    WaitForPredicate([&] {
        return root->GetReference().ConfigurationGeneration == 1;
    });
    auto attempts = client->GetAttempts();
    const auto& failed = attempts[0];
    const auto& retry = attempts[1];
    EXPECT_EQ(1u, failed.ConfigurationGeneration);
    EXPECT_EQ(failed.ConfigurationGeneration, retry.ConfigurationGeneration);
    EXPECT_EQ(failed.Dependencies, retry.Dependencies);
    EXPECT_EQ(1u, middle->GetPendingPreparationCount());
    middle->CompletePreparation(0, CreateResourceRevision(9));
    WaitForPredicate([&] {
        return root->GetReference().ConfigurationGeneration == 2;
    });
}

TEST_F(TCompanionResourceTest, InitializesDependencyGraphInTopologicalOrder)
{
    auto loadClient = New<TFakeCompanionClient>();
    auto dependency = New<TTestCompanionResource>(
        CreateResourceContext("60s", "1ms", TResourceId("dependency")),
        CreateDynamicResourceContext(1),
        loadClient);
    NConcurrency::WaitFor(dependency->Load({})).ThrowOnError();

    auto parent = New<TTestCompanionResource>(
        CreateResourceContext(
            "60s",
            "1ms",
            TResourceId("parent"),
            std::pair(TResourceId("dependency"), TResourceId("Dictionary"))),
        CreateDynamicResourceContext(2),
        loadClient);
    NConcurrency::WaitFor(parent->Load({{TResourceId("Dictionary"), dependency}})).ThrowOnError();

    auto calls = loadClient->GetCalls();
    ASSERT_GE(calls.size(), 3u);
    EXPECT_EQ(TResourceId("dependency"), calls[calls.size() - 2].ResourceId);
    EXPECT_EQ(TResourceId("parent"), calls[calls.size() - 1].ResourceId);

    auto parentArgument = ConvertTo<TInitResourceCommandArg>(calls.back().Argument);
    ASSERT_EQ(1u, parentArgument.Dependencies.size());
    EXPECT_EQ(TResourceId("dependency"), parentArgument.Dependencies[0].ResourceId);
    ASSERT_TRUE(parentArgument.Dependencies[0].Alias);
    EXPECT_EQ(TResourceId("Dictionary"), *parentArgument.Dependencies[0].Alias);

    auto references = parent->GetCompanionResourceReferences(TResourceId("Greeting"));
    ASSERT_EQ(2u, references.size());
    EXPECT_EQ(TResourceId("dependency"), references[0].ResourceId);
    EXPECT_FALSE(references[0].Alias);
    EXPECT_EQ(TResourceId("parent"), references[1].ResourceId);
    ASSERT_TRUE(references[1].Alias);
    EXPECT_EQ(TResourceId("Greeting"), *references[1].Alias);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NCompanion
