#include <yt/yt/flow/library/cpp/common/unittests/mock/resource.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/resource.h>
#include <yt/yt/flow/library/cpp/common/resource_manager.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/context_switch.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/finally.h>

#include <util/system/type_name.h>

namespace NYT::NFlow {
namespace {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

class TControlledInstanceResource
    : public TResourceMockBase
{
public:
    TControlledInstanceResource(TResourceContextPtr context, TDynamicResourceContextPtr)
        : IsController(context->IsController)
    {
        SubscribeReconfigured(BIND([this] (const TDynamicResourceContextPtr&) {
            if (FailReconfigure) {
                GetCancelableContext()->Cancel(TError("Injected fatal reconfiguration failure"));
            }
        }));
    }

    const bool IsController;

    TPromise<void> Started = NewPromise<void>();
    TPromise<void> Completion = NewPromise<void>();
    std::atomic<int> LoadCount = 0;
    bool FailReconfigure = false;
    bool SuppressLoadCancellation = false;
    THashMap<TResourceId, IResourcePtr> Dependencies;

    TFuture<void> Load(const THashMap<TResourceId, IResourcePtr>& dependencies) override
    {
        ++LoadCount;
        Dependencies = dependencies;
        Started.TrySet();
        return SuppressLoadCancellation ? Completion.ToFuture().ToUncancelable() : Completion.ToFuture();
    }

    bool IsStopped() const
    {
        return GetCancelableContext()->IsCanceled();
    }

    TResourceRevisionState GetRevisionState() const override
    {
        return {};
    }

    NYTree::TYsonStructPtr GetParametersBase() const override
    {
        return nullptr;
    }

    NYTree::TYsonStructPtr GetDynamicParametersBase() const override
    {
        return nullptr;
    }
};

YT_FLOW_DEFINE_RESOURCE(TControlledInstanceResource);

class TStoppedInstanceResource
    : public TControlledInstanceResource
{
public:
    TStoppedInstanceResource(TResourceContextPtr context, TDynamicResourceContextPtr dynamicContext)
        : TControlledInstanceResource(std::move(context), std::move(dynamicContext))
    {
        GetCancelableContext()->Cancel(TError("Resource construction failed"));
    }
};

YT_FLOW_DEFINE_RESOURCE(TStoppedInstanceResource);

class TFiberInstanceResource
    : public TControlledInstanceResource
{
public:
    TFiberInstanceResource(TResourceContextPtr context, TDynamicResourceContextPtr dynamicContext)
        : TControlledInstanceResource(context, std::move(dynamicContext))
        , Invoker_(context->Invoker)
    { }

    TFuture<void> Load(const THashMap<TResourceId, IResourcePtr>& dependencies) override
    {
        return BIND([this, this_ = MakeStrong(this), dependencies] {
            WaitFor(TControlledInstanceResource::Load(dependencies)).ThrowOnError();
        }).AsyncVia(Invoker_)
            .Run();
    }

private:
    const IInvokerPtr Invoker_;
};

YT_FLOW_DEFINE_RESOURCE(TFiberInstanceResource);

class TYieldingDestructorInstanceResource
    : public TControlledInstanceResource
{
public:
    TYieldingDestructorInstanceResource(TResourceContextPtr context, TDynamicResourceContextPtr dynamicContext)
        : TControlledInstanceResource(std::move(context), std::move(dynamicContext))
    { }

    ~TYieldingDestructorInstanceResource() override
    {
        DestructionStarted.Set();
        WaitFor(DestructionCompletion.ToFuture()).ThrowOnError();
    }

    TPromise<void> DestructionStarted = NewPromise<void>();
    TPromise<void> DestructionCompletion = NewPromise<void>();
};

YT_FLOW_DEFINE_RESOURCE(TYieldingDestructorInstanceResource);

class TResourceInstanceManagerTest
    : public ::testing::Test
{
protected:
    const TActionQueuePtr Queue_ = New<TActionQueue>("ResourceTest");
    IResourceManagerPtr Manager_;
    THashMap<TResourceId, TResourceSpecPtr> Specs_;
    THashMap<TResourceInstanceId, TResourceInstancePtr> Instances_;
    THashMap<TResourceInstanceId, TResourceInstanceDynamicSpecPtr> DynamicSpecs_;

    void SetUp() override
    {
        CreateManager();
    }

    void CreateManager(std::optional<THashMap<std::string, ssize_t>> capabilities = {})
    {
        auto context = New<TResourceManagerContext>();
        context->Invoker = Queue_->GetInvoker();
        context->StatusProfiler = CreateSyncStatusProfiler();
        context->Capabilities = std::move(capabilities);
        Manager_ = CreateResourceManager(context);
    }

    void TearDown() override
    {
        Manager_.Reset();
        Queue_->Shutdown();
    }

    TResourceInstanceId Add(TResourceId resourceId = TResourceId("resource"))
    {
        auto spec = New<TResourceSpec>();
        spec->ResourceClassName = TypeName<TControlledInstanceResource>();
        Specs_[resourceId] = spec;
        auto instance = New<TResourceInstance>();
        instance->ResourceId = resourceId;
        instance->ResourceInstanceId = TResourceInstanceId(TGuid::Create());
        Instances_[instance->ResourceInstanceId] = instance;
        DynamicSpecs_[instance->ResourceInstanceId] = New<TResourceInstanceDynamicSpec>();
        return instance->ResourceInstanceId;
    }

    void FlushInvoker()
    {
        WaitFor(BIND([] {
        }).AsyncVia(Queue_->GetInvoker())
                .Run())
            .ThrowOnError();
    }

    void Reconfigure()
    {
        Manager_->ReconfigureInstances(Specs_, Instances_, DynamicSpecs_);
    }

    TIntrusivePtr<TControlledInstanceResource> Get(TResourceInstanceId id)
    {
        return DynamicPointerCast<TControlledInstanceResource>(Manager_->Get(id));
    }
};

TEST_F(TResourceInstanceManagerTest, PreloadWaitsForRetiredConsumerToReleaseCapacity)
{
    CreateManager(THashMap<std::string, ssize_t>{{"memory", 100}});
    auto oldId = Add(TResourceId("old"));
    GetOrCrash(Specs_, TResourceId("old"))->RequiredCapabilities = {{"memory", 60}};
    Reconfigure();
    auto oldResource = Get(oldId);
    oldResource->Completion.Set();
    WaitFor(Manager_->Load({oldId}))
        .ThrowOnError();

    Instances_.erase(oldId);
    auto newId = Add(TResourceId("new"));
    GetOrCrash(Specs_, TResourceId("new"))->RequiredCapabilities = {{"memory", 60}};
    GetOrCrash(DynamicSpecs_, newId)->Preload = true;
    Reconfigure();
    auto resource = Get(newId);
    auto futureLoaded = Manager_->Load({newId});
    FlushInvoker();
    EXPECT_FALSE(resource->Started.IsSet());
    EXPECT_FALSE(futureLoaded.IsSet());
    EXPECT_EQ(GetOrCrash(Manager_->CollectResourceInstanceStatuses(), newId)->LoadState, EResourceLoadState::Loading);

    oldResource.Reset();
    WaitFor(resource->Started.ToFuture().WithTimeout(TDuration::Seconds(3)))
        .ThrowOnError();
    EXPECT_FALSE(futureLoaded.IsSet());
    resource->Completion.Set();
    WaitFor(futureLoaded.WithTimeout(TDuration::Seconds(3)))
        .ThrowOnError();
}

TEST_F(TResourceInstanceManagerTest, CapacityAdmissionIsAtomicAcrossDimensions)
{
    CreateManager(THashMap<std::string, ssize_t>{{"memory", 100}, {"gpu", 2}});
    auto firstId = Add(TResourceId("first"));
    auto blockedId = Add(TResourceId("blocked"));
    auto fittingId = Add(TResourceId("fitting"));
    GetOrCrash(Specs_, TResourceId("first"))->RequiredCapabilities = {{"memory", 60}, {"gpu", 1}};
    GetOrCrash(Specs_, TResourceId("blocked"))->RequiredCapabilities = {{"memory", 40}, {"gpu", 2}};
    GetOrCrash(Specs_, TResourceId("fitting"))->RequiredCapabilities = {{"memory", 40}, {"gpu", 1}};
    Reconfigure();
    auto first = Get(firstId);
    auto blocked = Get(blockedId);
    auto fitting = Get(fittingId);
    auto futureFirstLoaded = Manager_->Load({firstId});
    WaitFor(first->Started.ToFuture().WithTimeout(TDuration::Seconds(3)))
        .ThrowOnError();
    auto futureBlockedLoaded = Manager_->Load({blockedId});
    FlushInvoker();
    EXPECT_FALSE(blocked->Started.IsSet());
    auto futureFittingLoaded = Manager_->Load({fittingId});
    WaitFor(fitting->Started.ToFuture().WithTimeout(TDuration::Seconds(3)))
        .ThrowOnError();
    first->Completion.Set();
    fitting->Completion.Set();
    WaitFor(AllSucceeded(std::vector{futureFirstLoaded, futureFittingLoaded}))
        .ThrowOnError();

    Instances_.erase(firstId);
    Instances_.erase(fittingId);
    Reconfigure();
    auto futureFirstDestroyed = first->GetDestroyedFuture();
    first.Reset();
    WaitFor(futureFirstDestroyed.WithTimeout(TDuration::Seconds(3)))
        .ThrowOnError();
    FlushInvoker();
    EXPECT_FALSE(blocked->Started.IsSet());
    fitting.Reset();
    WaitFor(blocked->Started.ToFuture().WithTimeout(TDuration::Seconds(3)))
        .ThrowOnError();
    blocked->Completion.Set();
    WaitFor(futureBlockedLoaded.WithTimeout(TDuration::Seconds(3)))
        .ThrowOnError();
}

TEST_F(TResourceInstanceManagerTest, RemovedCapacityWaiterDoesNotLoadOrReserve)
{
    CreateManager(THashMap<std::string, ssize_t>{{"memory", 100}});
    auto oldId = Add(TResourceId("old"));
    auto waitingId = Add(TResourceId("waiting"));
    auto dependencyId = Add(TResourceId("dependency"));
    GetOrCrash(Specs_, TResourceId("old"))->RequiredCapabilities = {{"memory", 100}};
    GetOrCrash(Specs_, TResourceId("waiting"))->RequiredCapabilities = {{"memory", 100}};
    GetOrCrash(Specs_, TResourceId("waiting"))->Dependencies.emplace(TResourceId("dependency"), New<TResourceDescription>());
    Reconfigure();
    auto dependency = Get(dependencyId);
    dependency->Completion.Set();
    WaitFor(Manager_->Load({dependencyId}))
        .ThrowOnError();
    auto futureDependencyDestroyed = dependency->GetDestroyedFuture();
    dependency.Reset();
    auto old = Get(oldId);
    old->Completion.Set();
    WaitFor(Manager_->Load({oldId}))
        .ThrowOnError();
    auto waiting = Get(waitingId);
    auto futureCanceled = Manager_->Load({waitingId});
    FlushInvoker();
    EXPECT_FALSE(waiting->Started.IsSet());
    Instances_.erase(waitingId);
    Instances_.erase(dependencyId);
    Reconfigure();
    EXPECT_FALSE(WaitFor(futureCanceled.WithTimeout(TDuration::Seconds(3))).IsOK());
    WaitFor(futureDependencyDestroyed.WithTimeout(TDuration::Seconds(3)))
        .ThrowOnError();

    Instances_.erase(oldId);
    auto newId = Add(TResourceId("new"));
    GetOrCrash(Specs_, TResourceId("new"))->RequiredCapabilities = {{"memory", 100}};
    Reconfigure();
    auto resource = Get(newId);
    auto futureLoaded = Manager_->Load({newId});
    old.Reset();
    WaitFor(resource->Started.ToFuture().WithTimeout(TDuration::Seconds(3)))
        .ThrowOnError();
    EXPECT_FALSE(waiting->Started.IsSet());
    resource->Completion.Set();
    WaitFor(futureLoaded.WithTimeout(TDuration::Seconds(3)))
        .ThrowOnError();
}

TEST_F(TResourceInstanceManagerTest, CapacityIsAcquiredAfterDependenciesLoad)
{
    CreateManager(THashMap<std::string, ssize_t>{{"memory", 100}});
    auto parentId = Add(TResourceId("parent"));
    auto dependencyId = Add(TResourceId("dependency"));
    GetOrCrash(Specs_, TResourceId("parent"))->RequiredCapabilities = {{"memory", 40}};
    GetOrCrash(Specs_, TResourceId("dependency"))->RequiredCapabilities = {{"memory", 60}};
    GetOrCrash(Specs_, TResourceId("parent"))->Dependencies.emplace(TResourceId("dependency"), New<TResourceDescription>());
    Reconfigure();
    auto parent = Get(parentId);
    auto dependency = Get(dependencyId);
    auto futureLoaded = Manager_->Load({parentId});
    WaitFor(dependency->Started.ToFuture().WithTimeout(TDuration::Seconds(3)))
        .ThrowOnError();
    EXPECT_FALSE(parent->Started.IsSet());
    dependency->Completion.Set();
    WaitFor(parent->Started.ToFuture().WithTimeout(TDuration::Seconds(3)))
        .ThrowOnError();
    parent->Completion.Set();
    WaitFor(futureLoaded.WithTimeout(TDuration::Seconds(3)))
        .ThrowOnError();
}

TEST_F(TResourceInstanceManagerTest, FailedLoadKeepsCapacityUntilDestruction)
{
    CreateManager(THashMap<std::string, ssize_t>{{"memory", 100}});
    auto failedId = Add(TResourceId("failed"));
    auto newId = Add(TResourceId("new"));
    GetOrCrash(Specs_, TResourceId("failed"))->RequiredCapabilities = {{"memory", 100}};
    GetOrCrash(Specs_, TResourceId("new"))->RequiredCapabilities = {{"memory", 100}};
    Reconfigure();
    auto failed = Get(failedId);
    failed->Completion.Set(TError("Load failed"));
    EXPECT_FALSE(WaitFor(Manager_->Load({failedId})).IsOK());
    auto resource = Get(newId);
    auto futureLoaded = Manager_->Load({newId});
    FlushInvoker();
    EXPECT_FALSE(resource->Started.IsSet());
    Instances_.erase(failedId);
    Reconfigure();
    FlushInvoker();
    EXPECT_FALSE(resource->Started.IsSet());
    failed.Reset();
    WaitFor(resource->Started.ToFuture().WithTimeout(TDuration::Seconds(3)))
        .ThrowOnError();
    resource->Completion.Set();
    WaitFor(futureLoaded.WithTimeout(TDuration::Seconds(3)))
        .ThrowOnError();
}

TEST_F(TResourceInstanceManagerTest, ImpossibleCapabilityRequirementFailsWithoutLoading)
{
    CreateManager(THashMap<std::string, ssize_t>{{"memory", 100}});
    auto id = Add();
    GetOrCrash(Specs_, TResourceId("resource"))->RequiredCapabilities = {{"memory", 101}};
    Reconfigure();
    auto resource = Get(id);

    auto error = WaitFor(Manager_->Load({id}).WithTimeout(TDuration::Seconds(3)));

    EXPECT_FALSE(error.IsOK());
    EXPECT_THAT(error.GetMessage(), ::testing::HasSubstr("unavailable capability"));
    EXPECT_FALSE(resource->Started.IsSet());
}

TEST_F(TResourceInstanceManagerTest, ImpossibleDependencyCapabilityClosureFailsWithoutLoading)
{
    CreateManager(THashMap<std::string, ssize_t>{{"memory", 100}});
    auto parentId = Add(TResourceId("parent"));
    auto dependencyId = Add(TResourceId("dependency"));
    GetOrCrash(Specs_, TResourceId("parent"))->RequiredCapabilities = {{"memory", 60}};
    GetOrCrash(Specs_, TResourceId("dependency"))->RequiredCapabilities = {{"memory", 60}};
    GetOrCrash(Specs_, TResourceId("parent"))->Dependencies.emplace(TResourceId("dependency"), New<TResourceDescription>());
    Reconfigure();
    auto parent = Get(parentId);
    auto dependency = Get(dependencyId);

    auto futureLoaded = Manager_->Load({parentId});

    auto error = WaitFor(futureLoaded.WithTimeout(TDuration::Seconds(3)));
    EXPECT_FALSE(error.IsOK());
    EXPECT_THAT(error.GetMessage(), ::testing::HasSubstr("unavailable capability"));
    EXPECT_FALSE(parent->Started.IsSet());
    EXPECT_FALSE(dependency->Started.IsSet());
}

TEST_F(TResourceInstanceManagerTest, ImpossibleJobResourceSetFailsWithoutStartingLoads)
{
    CreateManager(THashMap<std::string, ssize_t>{{"memory", 100}});
    auto firstId = Add(TResourceId("first"));
    auto secondId = Add(TResourceId("second"));
    GetOrCrash(Specs_, TResourceId("first"))->RequiredCapabilities = {{"memory", 60}};
    GetOrCrash(Specs_, TResourceId("second"))->RequiredCapabilities = {{"memory", 60}};
    Reconfigure();
    auto first = Get(firstId);
    auto second = Get(secondId);

    auto error = WaitFor(Manager_->Load({firstId, secondId}).WithTimeout(TDuration::Seconds(3)));

    EXPECT_FALSE(error.IsOK());
    EXPECT_THAT(error.GetMessage(), ::testing::HasSubstr("unavailable capability"));
    EXPECT_FALSE(first->Started.IsSet());
    EXPECT_FALSE(second->Started.IsSet());

    first->Completion.Set();
    WaitFor(Manager_->Load({firstId}).WithTimeout(TDuration::Seconds(3)))
        .ThrowOnError();
}

TEST_F(TResourceInstanceManagerTest, SharedDependencyCapabilityIsCountedOnce)
{
    CreateManager(THashMap<std::string, ssize_t>{{"memory", 100}});
    auto parentId = Add(TResourceId("parent"));
    auto leftId = Add(TResourceId("left"));
    auto rightId = Add(TResourceId("right"));
    auto sharedId = Add(TResourceId("shared"));
    GetOrCrash(Specs_, TResourceId("parent"))->RequiredCapabilities = {{"memory", 20}};
    GetOrCrash(Specs_, TResourceId("left"))->RequiredCapabilities = {{"memory", 20}};
    GetOrCrash(Specs_, TResourceId("right"))->RequiredCapabilities = {{"memory", 20}};
    GetOrCrash(Specs_, TResourceId("shared"))->RequiredCapabilities = {{"memory", 40}};
    GetOrCrash(Specs_, TResourceId("parent"))->Dependencies.emplace(TResourceId("left"), New<TResourceDescription>());
    GetOrCrash(Specs_, TResourceId("parent"))->Dependencies.emplace(TResourceId("right"), New<TResourceDescription>());
    GetOrCrash(Specs_, TResourceId("left"))->Dependencies.emplace(TResourceId("shared"), New<TResourceDescription>());
    GetOrCrash(Specs_, TResourceId("right"))->Dependencies.emplace(TResourceId("shared"), New<TResourceDescription>());
    Reconfigure();
    auto parent = Get(parentId);
    auto left = Get(leftId);
    auto right = Get(rightId);
    auto shared = Get(sharedId);
    parent->Completion.Set();
    left->Completion.Set();
    right->Completion.Set();
    shared->Completion.Set();

    WaitFor(Manager_->Load({parentId, sharedId}).WithTimeout(TDuration::Seconds(3)))
        .ThrowOnError();

    EXPECT_TRUE(parent->Started.IsSet());
    EXPECT_TRUE(left->Started.IsSet());
    EXPECT_TRUE(right->Started.IsSet());
    EXPECT_TRUE(shared->Started.IsSet());
    EXPECT_EQ(parent->LoadCount, 1);
    EXPECT_EQ(left->LoadCount, 1);
    EXPECT_EQ(right->LoadCount, 1);
    EXPECT_EQ(shared->LoadCount, 1);
}

TEST_F(TResourceInstanceManagerTest, LazyAndSharedLoad)
{
    auto id = Add();
    Reconfigure();
    auto resource = Get(id);
    EXPECT_EQ(Manager_->CollectResourceInstanceStatuses().at(id)->LoadState, EResourceLoadState::NotLoaded);
    EXPECT_EQ(resource->LoadCount, 0);
    auto first = Manager_->Load({id});
    auto second = Manager_->Load({id});
    WaitFor(resource->Started.ToFuture()).ThrowOnError();
    EXPECT_EQ(resource->LoadCount, 1);
    EXPECT_EQ(Manager_->CollectResourceInstanceStatuses().at(id)->LoadState, EResourceLoadState::Loading);
    resource->Completion.Set();
    WaitFor(first).ThrowOnError();
    WaitFor(second).ThrowOnError();
    EXPECT_EQ(Manager_->CollectResourceInstanceStatuses().at(id)->LoadState, EResourceLoadState::Loaded);
}

TEST_F(TResourceInstanceManagerTest, ReconfigureIsolatesResourceErrors)
{
    auto first = Add("first");
    auto second = Add("second");
    Reconfigure();
    auto firstResource = Get(first);
    auto secondResource = Get(second);
    int attempts = 0;
    for (auto id : {first, second}) {
        Get(id)->SubscribeReconfigured(BIND([&] (const TDynamicResourceContextPtr&) {
            ++attempts;
            THROW_ERROR_EXCEPTION("Reconfiguration failed");
        }));
        auto spec = New<TDynamicResourceSpec>();
        spec->FileProviderDiscoverPeriod = TDuration::Seconds(99);
        DynamicSpecs_[id]->DynamicResourceSpec = std::move(spec);
    }

    EXPECT_NO_THROW(Reconfigure());
    EXPECT_EQ(attempts, 2);
    EXPECT_TRUE(firstResource->IsStopped());
    EXPECT_TRUE(secondResource->IsStopped());
}

TEST_F(TResourceInstanceManagerTest, FailureIsCachedUntilReplacement)
{
    auto id = Add();
    Reconfigure();
    auto resource = Get(id);
    auto first = Manager_->Load({id});
    auto error = TError("Instance failed");
    resource->Completion.Set(error);
    EXPECT_FALSE(WaitFor(first).IsOK());
    EXPECT_FALSE(WaitFor(Manager_->Load({id})).IsOK());
    auto status = Manager_->CollectResourceInstanceStatuses().at(id);
    EXPECT_EQ(status->LoadState, EResourceLoadState::Failed);
    EXPECT_EQ(status->LoadError, error);
    Reconfigure();
    EXPECT_THROW(Manager_->Get(id), std::exception);
    EXPECT_EQ(resource->LoadCount, 1);
    Instances_.clear();
    auto replacement = Add();
    Reconfigure();
    EXPECT_NE(Get(replacement), resource);
    EXPECT_EQ(Manager_->CollectResourceInstanceStatuses().at(replacement)->LoadState, EResourceLoadState::NotLoaded);
    EXPECT_FALSE(Manager_->CollectResourceInstanceStatuses().contains(id));
    EXPECT_THROW(Manager_->Get(id), std::exception);
}

TEST_F(TResourceInstanceManagerTest, LoadFailureStopsResourceAndDependent)
{
    auto rootId = Add(TResourceId("root"));
    auto dependentId = Add(TResourceId("dependent"));
    GetOrCrash(Specs_, TResourceId("dependent"))->Dependencies[TResourceId("root")] = New<TResourceDescription>();
    Reconfigure();
    auto root = Get(rootId);
    auto dependent = Get(dependentId);
    auto futureLoaded = Manager_->Load({dependentId});
    WaitFor(root->Started.ToFuture())
        .ThrowOnError();
    root->Completion.Set(TError(TErrorCode(12345), "Failed to load root"));
    EXPECT_FALSE(WaitFor(futureLoaded).IsOK());
    FlushInvoker();
    EXPECT_TRUE(root->IsStopped());
    EXPECT_TRUE(dependent->IsStopped());
}

TEST_F(TResourceInstanceManagerTest, DependencySubscriptionDoesNotRetainUnloadedConsumer)
{
    auto rootId = Add(TResourceId("root"));
    auto dependentId = Add(TResourceId("dependent"));
    GetOrCrash(Specs_, TResourceId("dependent"))->Dependencies[TResourceId("root")] = New<TResourceDescription>();
    Reconfigure();
    auto root = Get(rootId);
    auto dependent = Get(dependentId);
    auto futureDestroyed = dependent->GetDestroyedFuture();
    auto weakDependent = MakeWeak(dependent);
    Instances_.erase(dependentId);
    dependent.Reset();
    Reconfigure();
    WaitFor(futureDestroyed)
        .ThrowOnError();
    EXPECT_TRUE(weakDependent.IsExpired());
    EXPECT_NO_THROW(root->GetCancelableContext()->Cancel(TError(NYT::EErrorCode::Canceled, "Resource instance stopped")));
}

TEST_F(TResourceInstanceManagerTest, RetirementReleasesDependentCancellationContexts)
{
    auto rootId = Add(TResourceId("root"));
    Reconfigure();
    auto root = Get(rootId);
    for (int iteration = 0; iteration < 3; ++iteration) {
        auto dependentId = Add(TResourceId("dependent"));
        GetOrCrash(Specs_, TResourceId("dependent"))->Dependencies[TResourceId("root")] = New<TResourceDescription>();
        Reconfigure();
        auto weakContext = MakeWeak(Get(dependentId)->GetCancelableContext());
        auto futureDestroyed = Get(dependentId)->GetDestroyedFuture();
        Instances_.erase(dependentId);
        Reconfigure();
        WaitFor(futureDestroyed.WithTimeout(TDuration::Seconds(3)))
            .ThrowOnError();
        EXPECT_TRUE(weakContext.IsExpired());
        EXPECT_FALSE(root->IsStopped());
    }
}

TEST_F(TResourceInstanceManagerTest, AlreadyCanceledDependentDoesNotCancelDependency)
{
    auto rootId = Add(TResourceId("root"));
    Reconfigure();
    auto root = Get(rootId);
    auto dependentId = Add(TResourceId("dependent"));
    auto& spec = GetOrCrash(Specs_, TResourceId("dependent"));
    spec->ResourceClassName = TypeName<TStoppedInstanceResource>();
    spec->Dependencies[TResourceId("root")] = New<TResourceDescription>();
    Reconfigure();
    EXPECT_THROW(Manager_->Get(dependentId), std::exception);
    Instances_.erase(dependentId);
    Reconfigure();
    EXPECT_FALSE(root->IsStopped());
}

TEST_F(TResourceInstanceManagerTest, FatalStopCompletesPendingLoad)
{
    auto id = Add();
    Reconfigure();
    auto resource = Get(id);
    auto futureLoaded = Manager_->Load({id});
    WaitFor(resource->Started.ToFuture())
        .ThrowOnError();
    resource->GetCancelableContext()->Cancel(TError(TErrorCode(12345), "Failed during load"));
    auto error = WaitFor(futureLoaded);
    EXPECT_TRUE(error.FindMatching(TErrorCode(12345)));
    resource->Completion.TrySet();
}

TEST_F(TResourceInstanceManagerTest, FatalStopCompletesUncancelableLoad)
{
    auto id = Add();
    Reconfigure();
    auto resource = Get(id);
    resource->SuppressLoadCancellation = true;
    auto releaseLoad = Finally([&] {
        resource->Completion.TrySet();
    });
    auto futureLoaded = Manager_->Load({id});
    WaitFor(resource->Started.ToFuture())
        .ThrowOnError();
    resource->GetCancelableContext()->Cancel(TError(TErrorCode(12345), "Failed during uncancelable load"));
    auto error = WaitFor(futureLoaded.WithTimeout(TDuration::Seconds(5)));
    EXPECT_TRUE(error.FindMatching(TErrorCode(12345))) << ToString(error);
}

TEST_F(TResourceInstanceManagerTest, ReconfigureFailureIsContainedAndTerminal)
{
    auto id = Add();
    auto independentId = Add(TResourceId("independent"));
    Reconfigure();
    auto resource = Get(id);
    auto independent = Get(independentId);
    resource->Completion.Set();
    independent->Completion.Set();
    WaitFor(Manager_->Load({id, independentId}))
        .ThrowOnError();
    resource->FailReconfigure = true;
    auto revision = New<TResourceRevision>();
    revision->RevisionId = 1;
    GetOrCrash(DynamicSpecs_, id)->TargetRevision = revision;

    EXPECT_NO_THROW(Reconfigure());
    FlushInvoker();
    auto statuses = Manager_->CollectResourceInstanceStatuses();
    EXPECT_EQ(GetOrCrash(statuses, id)->LoadState, EResourceLoadState::Failed);
    EXPECT_FALSE(GetOrCrash(statuses, id)->LoadError.IsOK());
    EXPECT_TRUE(resource->IsStopped());
    EXPECT_THROW(Manager_->Get(id), std::exception);
    EXPECT_FALSE(WaitFor(Manager_->Load({id})).IsOK());
    EXPECT_EQ(GetOrCrash(statuses, independentId)->LoadState, EResourceLoadState::Loaded);
    EXPECT_FALSE(independent->IsStopped());
    EXPECT_TRUE(WaitFor(Manager_->Load({independentId})).IsOK());
}

TEST_F(TResourceInstanceManagerTest, StoppedResourceFailsTransitiveDependents)
{
    auto rootId = Add(TResourceId("root"));
    auto middleId = Add(TResourceId("middle"));
    auto leafId = Add(TResourceId("leaf"));
    auto independentId = Add(TResourceId("independent"));
    GetOrCrash(Specs_, TResourceId("middle"))->Dependencies.emplace(TResourceId("root"), New<TResourceDescription>());
    GetOrCrash(Specs_, TResourceId("leaf"))->Dependencies.emplace(TResourceId("middle"), New<TResourceDescription>());
    GetOrCrash(Specs_, TResourceId("leaf"))->Dependencies.emplace(TResourceId("root"), New<TResourceDescription>());
    Reconfigure();
    auto root = Get(rootId);
    auto middle = Get(middleId);
    auto leaf = Get(leafId);
    auto independent = Get(independentId);
    for (const auto& resource : {root, middle, leaf, independent}) {
        resource->Completion.Set();
    }
    WaitFor(Manager_->Load({leafId, independentId}))
        .ThrowOnError();

    root->GetCancelableContext()->Cancel(TError(NYT::EErrorCode::Canceled, "Resource instance stopped"));
    FlushInvoker();
    auto statuses = Manager_->CollectResourceInstanceStatuses();
    for (auto id : {rootId, middleId, leafId}) {
        EXPECT_EQ(GetOrCrash(statuses, id)->LoadState, EResourceLoadState::Failed);
        EXPECT_FALSE(GetOrCrash(statuses, id)->LoadError.IsOK());
        EXPECT_FALSE(WaitFor(Manager_->Load({id})).IsOK());
    }
    EXPECT_TRUE(middle->IsStopped());
    EXPECT_TRUE(leaf->IsStopped());
    EXPECT_FALSE(independent->IsStopped());
    EXPECT_EQ(GetOrCrash(statuses, independentId)->LoadState, EResourceLoadState::Loaded);
}

TEST_F(TResourceInstanceManagerTest, FirstStopReasonIsRetainedAndReportedOnce)
{
    auto id = Add();
    Reconfigure();
    auto resource = Get(id);
    resource->Completion.Set();
    WaitFor(Manager_->Load({id}))
        .ThrowOnError();
    int notifications = 0;
    resource->GetCancelableContext()->SubscribeCanceled(BIND([&] (const TError& error) {
        ++notifications;
        EXPECT_TRUE(error.FindMatching(TErrorCode(12345)));
        EXPECT_FALSE(error.FindMatching(TErrorCode(12346)));
    }));
    resource->GetCancelableContext()->Cancel(TError(TErrorCode(12345), "Original background failure"));
    resource->GetCancelableContext()->Cancel(TError(TErrorCode(12346), "Later failure"));
    FlushInvoker();
    FlushInvoker();
    EXPECT_EQ(notifications, 1);
    auto status = GetOrCrash(Manager_->CollectResourceInstanceStatuses(), id);
    EXPECT_EQ(status->LoadState, EResourceLoadState::Failed);
    EXPECT_TRUE(status->LoadError.FindMatching(TErrorCode(12345)));
    EXPECT_FALSE(status->LoadError.FindMatching(TErrorCode(12346)));
}

TEST_F(TResourceInstanceManagerTest, RetiredStopDoesNotFailReplacement)
{
    auto id = Add();
    Reconfigure();
    auto retired = Get(id);
    Instances_.clear();
    auto replacementId = Add();
    Reconfigure();
    retired->GetCancelableContext()->Cancel(TError("Late failure"));
    FlushInvoker();
    auto replacement = Get(replacementId);
    EXPECT_FALSE(replacement->IsStopped());
    auto statuses = Manager_->CollectResourceInstanceStatuses();
    EXPECT_FALSE(statuses.contains(id));
    EXPECT_EQ(GetOrCrash(statuses, replacementId)->LoadState, EResourceLoadState::NotLoaded);
    EXPECT_TRUE(GetOrCrash(statuses, replacementId)->LoadError.IsOK());
}

TEST_F(TResourceInstanceManagerTest, IndependentLoadIgnoresFailedAlwaysOnResource)
{
    auto failedId = Add(TResourceId("failed"));
    auto independentId = Add(TResourceId("independent"));
    GetOrCrash(Specs_, TResourceId("failed"))->AlwaysOn = true;
    Reconfigure();
    auto failed = Get(failedId);
    failed->Completion.Set(TError("Injected load failure"));
    EXPECT_FALSE(WaitFor(Manager_->Load({failedId})).IsOK());
    auto independent = Get(independentId);
    independent->Completion.Set();
    EXPECT_TRUE(WaitFor(Manager_->Load({independentId})).IsOK());
}

TEST_F(TResourceInstanceManagerTest, RemovalReleasesOwnershipAndKeepsOldStatusSeparate)
{
    auto id = Add();
    Reconfigure();
    auto resource = Get(id);
    auto weak = MakeWeak(resource);
    auto destroyed = resource->GetDestroyedFuture();
    Instances_.clear();
    auto replacement = Add();
    Reconfigure();
    Manager_->FeedStatus(id, 7, 2);
    Manager_->FeedStatus(replacement, 3, 1);
    auto statuses = Manager_->CollectResourceInstanceStatuses();
    EXPECT_EQ(statuses.size(), 1u);
    EXPECT_FALSE(statuses.contains(id));
    EXPECT_TRUE(statuses.contains(replacement));
    resource.Reset();
    WaitFor(destroyed.WithTimeout(TDuration::Seconds(3))).ThrowOnError();
    EXPECT_TRUE(weak.IsExpired());
    EXPECT_FALSE(Manager_->CollectResourceInstanceStatuses().contains(id));
}

TEST_F(TResourceInstanceManagerTest, ReplacementWaitsForYieldingPredecessorDestruction)
{
    auto oldId = Add();
    Specs_.at(TResourceId("resource"))->ResourceClassName = TypeName<TYieldingDestructorInstanceResource>();
    Reconfigure();
    auto oldResource = DynamicPointerCast<TYieldingDestructorInstanceResource>(Manager_->Get(oldId));
    auto destructionStarted = oldResource->DestructionStarted.ToFuture();
    auto destructionCompletion = oldResource->DestructionCompletion;
    auto destroyed = oldResource->GetDestroyedFuture();
    oldResource.Reset();

    Instances_.clear();
    auto replacementId = Add();
    WaitFor(BIND([&] {
        TForbidContextSwitchGuard guard;
        Reconfigure();
    }).AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();
    WaitFor(destructionStarted.WithTimeout(TDuration::Seconds(3))).ThrowOnError();

    auto replacement = Get(replacementId);
    auto loaded = Manager_->Load({replacementId});
    FlushInvoker();
    EXPECT_FALSE(destroyed.IsSet());
    EXPECT_FALSE(replacement->Started.IsSet());
    EXPECT_FALSE(loaded.IsSet());

    destructionCompletion.Set();
    WaitFor(destroyed.WithTimeout(TDuration::Seconds(3))).ThrowOnError();
    WaitFor(replacement->Started.ToFuture().WithTimeout(TDuration::Seconds(3))).ThrowOnError();
    replacement->Completion.Set();
    WaitFor(loaded).ThrowOnError();
}

TEST_F(TResourceInstanceManagerTest, CancelingLoadReleasesRetiredDependencyOutsideHeartbeat)
{
    auto oldId = Add();
    auto dependencyId = Add(TResourceId("dependency"));
    Specs_.at(TResourceId("dependency"))->ResourceClassName = TypeName<TYieldingDestructorInstanceResource>();
    Reconfigure();
    auto oldResource = Get(oldId);
    auto dependency = DynamicPointerCast<TYieldingDestructorInstanceResource>(Manager_->Get(dependencyId));
    dependency->Completion.Set();
    WaitFor(Manager_->Load({dependencyId})).ThrowOnError();
    auto destructionStarted = dependency->DestructionStarted.ToFuture();
    auto destructionCompletion = dependency->DestructionCompletion;
    auto destroyed = dependency->GetDestroyedFuture();
    dependency.Reset();

    Instances_.erase(oldId);
    auto id = Add();
    Specs_.at(TResourceId("resource"))->Dependencies.emplace(TResourceId("dependency"), New<TResourceDescription>());
    Reconfigure();
    auto loaded = Manager_->Load({id});
    FlushInvoker();

    Instances_.erase(dependencyId);
    auto replacementId = Add(TResourceId("dependency"));
    Reconfigure();
    FlushInvoker();
    EXPECT_FALSE(destroyed.IsSet());

    Instances_.erase(id);
    WaitFor(BIND([&] {
        TForbidContextSwitchGuard guard;
        Reconfigure();
    }).AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();
    WaitFor(destructionStarted.WithTimeout(TDuration::Seconds(3))).ThrowOnError();

    auto replacement = Get(replacementId);
    auto replacementLoad = Manager_->Load({replacementId});
    FlushInvoker();
    EXPECT_FALSE(destroyed.IsSet());
    EXPECT_FALSE(replacement->Started.IsSet());

    destructionCompletion.Set();
    WaitFor(destroyed.WithTimeout(TDuration::Seconds(3))).ThrowOnError();
    EXPECT_FALSE(WaitFor(loaded.WithTimeout(TDuration::Seconds(3))).IsOK());
    EXPECT_TRUE(loaded.IsSet());
    WaitFor(replacement->Started.ToFuture().WithTimeout(TDuration::Seconds(3))).ThrowOnError();
    replacement->Completion.Set();
    WaitFor(replacementLoad).ThrowOnError();
}

TEST_F(TResourceInstanceManagerTest, DependenciesUsePinnedInstances)
{
    auto dependencyId = Add(TResourceId("dependency"));
    auto id = Add();
    auto description = New<TResourceDescription>();
    description->Alias = TResourceId("alias");
    Specs_.at(TResourceId("resource"))->Dependencies.emplace(TResourceId("dependency"), description);
    Reconfigure();
    auto dependency = Get(dependencyId);
    auto resource = Get(id);
    auto loaded = Manager_->Load({id});
    WaitFor(dependency->Started.ToFuture().WithTimeout(TDuration::Seconds(3))).ThrowOnError();
    EXPECT_EQ(resource->LoadCount, 0);
    dependency->Completion.Set();
    WaitFor(resource->Started.ToFuture()).ThrowOnError();
    EXPECT_EQ(resource->Dependencies.at(TResourceId("alias")), dependency);
    resource->Completion.Set();
    WaitFor(loaded).ThrowOnError();
    Instances_.erase(dependencyId);
    auto replacement = Add(TResourceId("dependency"));
    Reconfigure();
    EXPECT_EQ(resource->Dependencies.at(TResourceId("alias")), dependency);
    EXPECT_NE(Get(replacement), dependency);
}

TEST_F(TResourceInstanceManagerTest, PendingLoadDoesNotBlockRemoval)
{
    auto id = Add();
    Reconfigure();
    auto resource = Get(id);
    auto completion = resource->Completion;
    auto started = resource->Started.ToFuture();
    auto loaded = Manager_->Load({id});
    WaitFor(started).ThrowOnError();
    FlushInvoker();
    Instances_.clear();
    Reconfigure();
    resource.Reset();
    EXPECT_TRUE(Manager_->CollectResourceInstanceStatuses().empty());
    EXPECT_FALSE(WaitFor(loaded.WithTimeout(TDuration::Seconds(3))).IsOK());
    EXPECT_TRUE(loaded.IsSet());
    EXPECT_TRUE(completion.IsCanceled());
    WaitFor(BIND([] {
    }).AsyncVia(Queue_->GetInvoker())
            .Run())
        .ThrowOnError();
    EXPECT_TRUE(Manager_->CollectResourceInstanceStatuses().empty());
}

TEST_F(TResourceInstanceManagerTest, OldLoadCompletionDoesNotChangeReplacementStatus)
{
    auto oldId = Add();
    Reconfigure();
    auto oldResource = Get(oldId);
    // Model a load that acknowledges cancellation only when the test completes it.
    oldResource->Completion.OnCanceled(BIND([] (const TError&) {
    }));
    auto oldLoad = Manager_->Load({oldId});
    WaitFor(oldResource->Started.ToFuture()).ThrowOnError();
    Instances_.clear();
    auto newId = Add();
    Reconfigure();
    auto newResource = Get(newId);
    auto newLoad = Manager_->Load({newId});
    FlushInvoker();
    EXPECT_FALSE(newResource->Started.IsSet());
    oldResource->Completion.Set(TError("Old instance failed"));
    EXPECT_FALSE(WaitFor(oldLoad).IsOK());
    FlushInvoker();
    EXPECT_FALSE(newResource->Started.IsSet());
    oldResource.Reset();
    WaitFor(newResource->Started.ToFuture().WithTimeout(TDuration::Seconds(3))).ThrowOnError();
    Manager_->FeedStatus(oldId, 100, 0);
    auto statuses = Manager_->CollectResourceInstanceStatuses();
    ASSERT_EQ(statuses.size(), 1u);
    EXPECT_EQ(statuses.at(newId)->LoadState, EResourceLoadState::Loading);
    EXPECT_TRUE(statuses.at(newId)->LoadError.IsOK());
    EXPECT_FALSE(WaitFor(Manager_->Load({oldId})).IsOK());
    newResource->Completion.Set();
    WaitFor(newLoad).ThrowOnError();
    EXPECT_EQ(Manager_->CollectResourceInstanceStatuses().at(newId)->LoadState, EResourceLoadState::Loaded);
}

TEST_F(TResourceInstanceManagerTest, ReplacementWaitsForRetainedPredecessor)
{
    auto oldId = Add();
    Reconfigure();
    auto oldResource = Get(oldId);
    auto oldLoad = Manager_->Load({oldId});
    oldResource->Completion.Set();
    WaitFor(oldLoad).ThrowOnError();

    Instances_.clear();
    Reconfigure();
    auto newId = Add();
    Reconfigure();
    auto newResource = Get(newId);
    auto loaded = Manager_->Load({newId});
    FlushInvoker();
    EXPECT_FALSE(newResource->Started.IsSet());
    EXPECT_FALSE(loaded.IsSet());

    oldResource.Reset();
    WaitFor(newResource->Started.ToFuture().WithTimeout(TDuration::Seconds(3))).ThrowOnError();
    newResource->Completion.Set();
    WaitFor(loaded).ThrowOnError();
}

TEST_F(TResourceInstanceManagerTest, SkippedReplacementPreservesRetirementBarrier)
{
    auto firstId = Add();
    Reconfigure();
    auto first = Get(firstId);
    Instances_.clear();
    auto middleId = Add();
    Reconfigure();
    auto middle = Get(middleId);
    auto middleStarted = middle->Started.ToFuture();
    auto middleLoad = Manager_->Load({middleId});
    FlushInvoker();
    EXPECT_FALSE(middleStarted.IsSet());
    middle->Completion.Set();
    Instances_.clear();
    Reconfigure();
    auto middleWeak = MakeWeak(middle);
    auto middleDestroyed = middle->GetDestroyedFuture();
    middle.Reset();
    WaitFor(middleDestroyed.WithTimeout(TDuration::Seconds(3))).ThrowOnError();
    EXPECT_TRUE(middleWeak.IsExpired());

    auto lastId = Add();
    Reconfigure();
    auto last = Get(lastId);
    auto lastLoad = Manager_->Load({lastId});
    FlushInvoker();
    EXPECT_FALSE(last->Started.IsSet());
    first.Reset();
    WaitFor(last->Started.ToFuture().WithTimeout(TDuration::Seconds(3))).ThrowOnError();
    EXPECT_FALSE(WaitFor(middleLoad).IsOK());
    EXPECT_FALSE(WaitFor(middleStarted).IsOK());
    last->Completion.Set();
    WaitFor(lastLoad).ThrowOnError();
}

TEST_F(TResourceInstanceManagerTest, PendingLoadRetainsPredecessorUntilCompletion)
{
    auto oldId = Add();
    Reconfigure();
    auto oldResource = Get(oldId);
    // Model a load that acknowledges cancellation only when the test completes it.
    oldResource->Completion.OnCanceled(BIND([] (const TError&) {
    }));
    auto completion = oldResource->Completion;
    auto weak = MakeWeak(oldResource);
    auto oldLoad = Manager_->Load({oldId});
    WaitFor(oldResource->Started.ToFuture()).ThrowOnError();
    Instances_.clear();
    auto newId = Add();
    Reconfigure();
    auto newResource = Get(newId);
    auto newLoad = Manager_->Load({newId});
    oldResource.Reset();
    FlushInvoker();
    EXPECT_FALSE(weak.IsExpired());
    EXPECT_FALSE(newResource->Started.IsSet());
    completion.Set();
    EXPECT_FALSE(WaitFor(oldLoad).IsOK());
    WaitFor(newResource->Started.ToFuture().WithTimeout(TDuration::Seconds(3))).ThrowOnError();
    EXPECT_TRUE(weak.IsExpired());
    newResource->Completion.Set();
    WaitFor(newLoad).ThrowOnError();
}

TEST_F(TResourceInstanceManagerTest, MissingDependencyCompletesCachedLoadWithError)
{
    CreateManager(THashMap<std::string, ssize_t>{});
    auto id = Add();
    Specs_.at(TResourceId("resource"))->Dependencies.emplace(TResourceId("missing"), New<TResourceDescription>());
    Reconfigure();
    auto resource = Get(id);
    auto first = Manager_->Load({id});
    EXPECT_FALSE(WaitFor(first.WithTimeout(TDuration::Seconds(3))).IsOK());
    EXPECT_TRUE(first.IsSet());
    auto second = Manager_->Load({id});
    EXPECT_FALSE(WaitFor(second.WithTimeout(TDuration::Seconds(3))).IsOK());
    EXPECT_TRUE(second.IsSet());
    EXPECT_EQ(resource->LoadCount, 0);
}

TEST_F(TResourceInstanceManagerTest, RemovedLogicalResourceReturnsError)
{
    auto id = Add();
    Reconfigure();
    auto resource = Get(id);
    Instances_.clear();
    Reconfigure();
    EXPECT_THROW(Manager_->Get(TResourceId("resource")), std::exception);
    EXPECT_FALSE(WaitFor(Manager_->Load(TResourceId("resource"))).IsOK());
    Specs_.clear();
    Reconfigure();
    EXPECT_THROW(Manager_->Get(TResourceId("resource")), std::exception);
    EXPECT_FALSE(WaitFor(Manager_->Load(TResourceId("resource"))).IsOK());
}

TEST_F(TResourceInstanceManagerTest, EagerAssignmentsAndEmptyLayout)
{
    auto id = Add();
    Specs_.at(TResourceId("resource"))->AlwaysOn = true;
    Reconfigure();
    auto resource = Get(id);
    WaitFor(resource->Started.ToFuture()).ThrowOnError();
    resource->Completion.Set();
    WaitFor(Manager_->Load(THashSet<TResourceInstanceId>{})).ThrowOnError();
    Instances_.clear();
    Reconfigure();
    resource.Reset();
    EXPECT_TRUE(Manager_->CollectResourceInstanceStatuses().empty());
    Reconfigure();
    EXPECT_TRUE(Manager_->CollectResourceInstanceStatuses().empty());
}

TEST_F(TResourceInstanceManagerTest, RemovalCancelsRunningLoad)
{
    auto id = Add();
    Reconfigure();
    auto resource = Get(id);
    auto loaded = Manager_->Load({id});
    WaitFor(resource->Started.ToFuture()).ThrowOnError();
    FlushInvoker();

    Instances_.clear();
    Reconfigure();
    EXPECT_FALSE(WaitFor(loaded.WithTimeout(TDuration::Seconds(3))).IsOK());
    EXPECT_TRUE(loaded.IsSet());
    EXPECT_TRUE(resource->Completion.IsCanceled());
}

TEST_F(TResourceInstanceManagerTest, RemovalCancelsPendingLoadWithoutCancelingDependency)
{
    auto dependencyId = Add(TResourceId("dependency"));
    auto id = Add();
    Specs_.at(TResourceId("resource"))->Dependencies.emplace(TResourceId("dependency"), New<TResourceDescription>());
    Reconfigure();
    auto dependency = Get(dependencyId);
    auto resource = Get(id);
    auto dependencyLoad = Manager_->Load({dependencyId});
    auto loaded = Manager_->Load({id});
    WaitFor(dependency->Started.ToFuture()).ThrowOnError();

    Instances_.erase(id);
    Reconfigure();
    EXPECT_FALSE(WaitFor(loaded.WithTimeout(TDuration::Seconds(3))).IsOK());
    EXPECT_TRUE(loaded.IsSet());
    EXPECT_FALSE(dependency->Completion.IsCanceled());
    EXPECT_FALSE(resource->Started.IsSet());

    dependency->Completion.Set();
    WaitFor(dependencyLoad).ThrowOnError();
    EXPECT_FALSE(WaitFor(loaded).IsOK());
}

TEST_F(TResourceInstanceManagerTest, CancelingCallerDoesNotCancelSharedLoad)
{
    auto id = Add();
    Reconfigure();
    auto resource = Get(id);
    auto first = Manager_->Load({id});
    auto second = Manager_->Load({id});
    WaitFor(resource->Started.ToFuture()).ThrowOnError();
    first.Cancel(TError("Job stopped"));
    EXPECT_FALSE(resource->Completion.IsCanceled());
    resource->Completion.Set();
    WaitFor(second).ThrowOnError();
}

TEST_F(TResourceInstanceManagerTest, ReplacementWaitsForCancellationAcknowledgement)
{
    auto id = Add();
    Reconfigure();
    auto resource = Get(id);
    auto completion = resource->Completion;
    auto cancellationRequested = NewPromise<void>();
    completion.OnCanceled(BIND([manager = MakeWeak(Manager_), cancellationRequested] (const TError&) {
        // Cancellation callbacks must run outside the manager lock.
        auto strongManager = manager.Lock();
        EXPECT_EQ(strongManager->CollectResourceInstanceStatuses().size(), 1u);
        cancellationRequested.TrySet();
    }));
    auto loaded = Manager_->Load({id});
    WaitFor(resource->Started.ToFuture()).ThrowOnError();
    FlushInvoker();
    auto weakResource = MakeWeak(resource);
    Instances_.clear();
    auto replacementId = Add();
    Reconfigure();
    auto replacement = Get(replacementId);
    auto replacementLoad = Manager_->Load({replacementId});
    resource.Reset();
    FlushInvoker();
    WaitFor(cancellationRequested.ToFuture().WithTimeout(TDuration::Seconds(3))).ThrowOnError();
    EXPECT_FALSE(weakResource.IsExpired());
    EXPECT_FALSE(replacement->Started.IsSet());

    completion.Set(TError(NYT::EErrorCode::Canceled, "Load canceled"));
    EXPECT_FALSE(WaitFor(loaded).IsOK());
    WaitFor(replacement->Started.ToFuture().WithTimeout(TDuration::Seconds(3))).ThrowOnError();
    EXPECT_TRUE(weakResource.IsExpired());
    replacement->Completion.Set();
    WaitFor(replacementLoad).ThrowOnError();
}

TEST_F(TResourceInstanceManagerTest, ManagerDestructionCancelsRunningLoad)
{
    auto id = Add();
    Reconfigure();
    auto resource = Get(id);
    auto loaded = Manager_->Load({id});
    WaitFor(resource->Started.ToFuture()).ThrowOnError();
    FlushInvoker();
    Manager_.Reset();
    EXPECT_FALSE(WaitFor(loaded.WithTimeout(TDuration::Seconds(3))).IsOK());
    EXPECT_TRUE(resource->Completion.IsCanceled());
    resource->Completion.TrySet(TError("Test cleanup"));
}

TEST_F(TResourceInstanceManagerTest, RemovalCancelsFiberLoad)
{
    auto id = Add();
    Specs_.at(TResourceId("resource"))->ResourceClassName = TypeName<TFiberInstanceResource>();
    Reconfigure();
    auto resource = Get(id);
    auto completion = resource->Completion;
    auto loaded = Manager_->Load({id});
    WaitFor(resource->Started.ToFuture()).ThrowOnError();
    auto destroyed = resource->GetDestroyedFuture();
    resource.Reset();

    Instances_.clear();
    Reconfigure();
    EXPECT_FALSE(WaitFor(loaded.WithTimeout(TDuration::Seconds(3))).IsOK());
    EXPECT_TRUE(loaded.IsSet());
    EXPECT_TRUE(completion.IsCanceled());
    completion.TrySet(TError("Test cleanup"));
    WaitFor(destroyed.WithTimeout(TDuration::Seconds(3))).ThrowOnError();
}

TEST_F(TResourceInstanceManagerTest, RemovalCancelsWaitForRetainedPredecessor)
{
    auto oldId = Add();
    Reconfigure();
    auto oldResource = Get(oldId);
    Instances_.clear();
    auto id = Add();
    Reconfigure();
    auto resource = Get(id);
    auto loaded = Manager_->Load({id});
    Instances_.clear();
    Reconfigure();
    EXPECT_FALSE(WaitFor(loaded.WithTimeout(TDuration::Seconds(3))).IsOK());
    EXPECT_TRUE(loaded.IsSet());
    EXPECT_FALSE(resource->Started.IsSet());
    oldResource.Reset();
    EXPECT_FALSE(WaitFor(loaded).IsOK());
}

TEST_F(TResourceInstanceManagerTest, ResourceContextPropagatesIsController)
{
    auto workerId = Add();
    Reconfigure();
    EXPECT_FALSE(Get(workerId)->IsController);

    auto controllerContext = New<TResourceManagerContext>();
    controllerContext->Invoker = Queue_->GetInvoker();
    controllerContext->StatusProfiler = CreateSyncStatusProfiler();
    controllerContext->IsController = true;
    auto controllerManager = CreateResourceManager(std::move(controllerContext));
    controllerManager->ReconfigureInstances(Specs_, Instances_, DynamicSpecs_);
    EXPECT_TRUE(DynamicPointerCast<TControlledInstanceResource>(controllerManager->Get(workerId))->IsController);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
