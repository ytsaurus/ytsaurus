#include <yt/yt/flow/library/cpp/common/unittests/mock/resource.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/public.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/resource.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/common/resource_manager.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/library/profiling/solomon/registry.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/actions/future.h>

#include <util/system/type_name.h>

namespace NYT::NFlow::NWorker {
namespace {

////////////////////////////////////////////////////////////////////////////////

using namespace NYTree;
using namespace NYson;
using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

YT_DEFINE_LEAKY_GLOBAL(NLogging::TLogger, Logger, "TestLogger");

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TSharedVector);

class TSharedVector
    : public TResourceMockBase
{
public:
    TSharedVector(TResourceContextPtr context, TDynamicResourceContextPtr /*dynamicContext*/)
        : Spec_(context->ResourceSpec)
    { }

    TFuture<void> Load(const THashMap<TResourceId, IResourcePtr>& /*dependencies*/) override
    {
        return OKFuture;
    }

    void AddItem(std::string item)
    {
        Items_.push_back(std::move(item));
    }

    std::vector<std::string> GetItems() const
    {
        return Items_;
    }

    TResourceRevisionState GetRevisionState() const override
    {
        return {};
    }

    TYsonStructPtr GetParametersBase() const final
    {
        return nullptr;
    }

    TYsonStructPtr GetDynamicParametersBase() const final
    {
        return nullptr;
    }

private:
    const TResourceSpecPtr Spec_;

    std::vector<std::string> Items_;
};

DEFINE_REFCOUNTED_TYPE(TSharedVector);

YT_FLOW_DEFINE_RESOURCE(TSharedVector);

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TTestResource);

class TTestResource
    : public TResourceMockBase
{
public:
    TTestResource(TResourceContextPtr context, TDynamicResourceContextPtr /*dynamicContext*/)
        : Spec_(context->ResourceSpec)
        , Name_(Spec_->Parameters->GetChildValueOrThrow<std::string>("name"))
    { }

    TFuture<void> Load(const THashMap<TResourceId, IResourcePtr>& dependencies) override
    {
        dependencies.at("base")->As<TSharedVector>()->AddItem(Name_);
        return OKFuture;
    }

    size_t GetDependenciesCount() const
    {
        return Spec_->Dependencies.size();
    }

    TResourceRevisionState GetRevisionState() const override
    {
        return {};
    }

    TYsonStructPtr GetParametersBase() const final
    {
        return nullptr;
    }

    TYsonStructPtr GetDynamicParametersBase() const final
    {
        return nullptr;
    }

private:
    const TResourceSpecPtr Spec_;
    std::string Name_;
};

DEFINE_REFCOUNTED_TYPE(TTestResource);

YT_FLOW_DEFINE_RESOURCE(TTestResource);

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TReconfigurableResource);

class TReconfigurableResource
    : public TResourceMockBase
{
public:
    TReconfigurableResource(TResourceContextPtr context, TDynamicResourceContextPtr /*dynamicContext*/)
        : Spec_(context->ResourceSpec)
    {
        SubscribeReconfigured(BIND([this] (const TDynamicResourceContextPtr&) {
            ++ReconfigureCount_;
        }));
    }

    TFuture<void> Load(const THashMap<TResourceId, IResourcePtr>& /*dependencies*/) override
    {
        return OKFuture;
    }

    int GetReconfigureCount() const
    {
        return ReconfigureCount_;
    }

    TResourceRevisionState GetRevisionState() const override
    {
        return {};
    }

    TYsonStructPtr GetParametersBase() const final
    {
        return nullptr;
    }

    TYsonStructPtr GetDynamicParametersBase() const final
    {
        return nullptr;
    }

private:
    const TResourceSpecPtr Spec_;
    int ReconfigureCount_ = 0;
};

DEFINE_REFCOUNTED_TYPE(TReconfigurableResource);

YT_FLOW_DEFINE_RESOURCE(TReconfigurableResource);

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TSlowResource);

// A resource whose Load() completes only when the test explicitly resolves the promise.
class TSlowResource
    : public TResourceMockBase
{
public:
    TSlowResource(TResourceContextPtr context, TDynamicResourceContextPtr /*dynamicContext*/)
        : ResourceId_(context->ResourceId)
        , ResourceInstanceId_(context->ResourceInstanceId)
        , ResourceIncarnationGeneration_(context->ResourceIncarnationGeneration)
        , IsController_(context->IsController)
    {
        LastResource_.store(this);
        // Register by resource id so a test can address several slow resources at once.
        auto guard = Guard(InstancesLock_);
        Instances_[ResourceId_] = this;
    }

    ~TSlowResource() override
    {
        // Use CAS to avoid a TOCTOU race: only clear LastResource_ if it still
        // points to this instance.
        TSlowResource* expected = this;
        LastResource_.compare_exchange_strong(expected, nullptr);
        auto guard = Guard(InstancesLock_);
        if (auto it = Instances_.find(ResourceId_); it != Instances_.end() && it->second == this) {
            Instances_.erase(it);
        }
    }

    TFuture<void> Load(const THashMap<TResourceId, IResourcePtr>& /*dependencies*/) override
    {
        LoadStarted_.TrySet();
        return LoadPromise_.ToFuture();
    }

    TResourceRevisionState GetRevisionState() const override
    {
        return {};
    }

    TYsonStructPtr GetParametersBase() const final
    {
        return nullptr;
    }

    TYsonStructPtr GetDynamicParametersBase() const final
    {
        return nullptr;
    }

    void CompleteLoad()
    {
        LoadPromise_.Set();
    }

    void FailLoad(const TError& error)
    {
        LoadPromise_.Set(error);
    }

    bool IsLoadStarted() const
    {
        return LoadStarted_.IsSet();
    }

    TFuture<void> GetLoadStartedFuture() const
    {
        return LoadStarted_.ToFuture();
    }

    TResourceInstanceId GetResourceInstanceId() const
    {
        return ResourceInstanceId_;
    }

    ui64 GetResourceIncarnationGeneration() const
    {
        return ResourceIncarnationGeneration_;
    }

    bool IsController() const
    {
        return IsController_;
    }

    static TSlowResourcePtr GetLastResource()
    {
        return MakeStrong(LastResource_.load());
    }

    // Looks up a slow resource by its resource id. Lets a test drive several slow
    // resources independently (GetLastResource only tracks the most recently created one).
    static TSlowResourcePtr GetById(const TResourceId& resourceId)
    {
        auto guard = Guard(InstancesLock_);
        auto it = Instances_.find(resourceId);
        return it != Instances_.end() ? MakeStrong(it->second) : nullptr;
    }

private:
    const TResourceId ResourceId_;
    const TResourceInstanceId ResourceInstanceId_;
    const ui64 ResourceIncarnationGeneration_;
    const bool IsController_;
    TPromise<void> LoadPromise_ = NewPromise<void>();
    TPromise<void> LoadStarted_ = NewPromise<void>();
    static std::atomic<TSlowResource*> LastResource_;
    static TSpinLock InstancesLock_;
    static THashMap<TResourceId, TSlowResource*> Instances_;
};

std::atomic<TSlowResource*> TSlowResource::LastResource_;
TSpinLock TSlowResource::InstancesLock_;
THashMap<TResourceId, TSlowResource*> TSlowResource::Instances_;

DEFINE_REFCOUNTED_TYPE(TSlowResource);

YT_FLOW_DEFINE_RESOURCE(TSlowResource);

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TRevisionAwareResource);

// Records target revisions delivered through Reconfigure and reports an applied revision id:
// by default the delivered one (instant switching), or an explicitly set lagging one.
class TRevisionAwareResource
    : public TResourceMockBase
{
public:
    TRevisionAwareResource(TResourceContextPtr context, TDynamicResourceContextPtr dynamicContext)
        : ResourceInstanceId_(context->ResourceInstanceId)
        , ResourceIncarnationGeneration_(context->ResourceIncarnationGeneration)
        , DynamicContext_(std::move(dynamicContext))
    {
        SubscribeReconfigured(BIND([this] (const TDynamicResourceContextPtr& context) {
            ++ReconfigureCount_;
            DynamicContext_ = context;
        }));
    }

    TFuture<void> Load(const THashMap<TResourceId, IResourcePtr>& /*dependencies*/) override
    {
        return OKFuture;
    }

    TResourceRevisionState GetRevisionState() const override
    {
        if (!DynamicContext_->TargetRevision) {
            return {};
        }
        auto targetRevisionId = DynamicContext_->TargetRevision->RevisionId;
        return {
            .AppliedRevisionId = ReportedRevisionId_ ? ReportedRevisionId_ : targetRevisionId,
            .TargetRevisionId = targetRevisionId,
            .ResourceInstanceId = ResourceInstanceId_,
            .ResourceIncarnationGeneration = ResourceIncarnationGeneration_,
        };
    }

    void SetReportedRevisionId(std::optional<i64> revisionId)
    {
        ReportedRevisionId_ = revisionId;
    }

    TResourceRevisionPtr GetTargetRevision() const
    {
        return DynamicContext_->TargetRevision;
    }

    int GetReconfigureCount() const
    {
        return ReconfigureCount_;
    }

    TYsonStructPtr GetParametersBase() const final
    {
        return nullptr;
    }

    TYsonStructPtr GetDynamicParametersBase() const final
    {
        return nullptr;
    }

private:
    const TResourceInstanceId ResourceInstanceId_;
    const ui64 ResourceIncarnationGeneration_;
    TDynamicResourceContextPtr DynamicContext_;
    std::optional<i64> ReportedRevisionId_;
    int ReconfigureCount_ = 0;
};

DEFINE_REFCOUNTED_TYPE(TRevisionAwareResource);

YT_FLOW_DEFINE_RESOURCE(TRevisionAwareResource);

////////////////////////////////////////////////////////////////////////////////

class TResourceManagerTest
    : public ::testing::Test
{
public:
    TResourceSpecPtr BuildTestResourceSpec(TResourceId name, std::vector<TResourceId> dependencies)
    {
        auto spec = New<TResourceSpec>();
        spec->ResourceClassName = TypeName<TTestResource>();
        spec->Parameters->AddChild("name", ConvertToNode(TYsonStringBuf(name.Underlying())));

        THashMap<TResourceId, TResourceDescriptionPtr> fullDependencies;
        for (const auto& resourceId : dependencies) {
            fullDependencies[resourceId] = New<TResourceDescription>();
        }
        fullDependencies["base_global"] = New<TResourceDescription>();
        fullDependencies["base_global"]->Alias = "base";
        spec->Dependencies = std::move(fullDependencies);
        return spec;
    }

    bool IsBefore(const std::string& first, const std::string& second, const std::vector<std::string>& items)
    {
        auto firstPos = std::find(items.begin(), items.end(), first) - items.begin();
        auto secondPos = std::find(items.begin(), items.end(), second) - items.begin();

        return firstPos < secondPos;
    }

    TResourceSpecPtr BuildReconfigurableResourceSpec()
    {
        auto spec = New<TResourceSpec>();
        spec->ResourceClassName = TypeName<TReconfigurableResource>();
        return spec;
    }

    TDynamicResourceSpecPtr BuildDynamicResourceSpec(const TString& paramValue)
    {
        auto dynamicSpec = New<TDynamicResourceSpec>();
        dynamicSpec->Parameters->AddChild("value", ConvertToNode(TYsonStringBuf(paramValue)));
        return dynamicSpec;
    }

    // A slow resource (retrievable via TSlowResource::GetById by its resource id) with optional
    // dependencies and an optional always-on flag.
    TResourceSpecPtr BuildSlowResourceSpec(
        std::vector<TResourceId> dependencies = {},
        bool alwaysOn = false)
    {
        auto spec = New<TResourceSpec>();
        spec->ResourceClassName = TypeName<TSlowResource>();
        spec->AlwaysOn = alwaysOn;

        THashMap<TResourceId, TResourceDescriptionPtr> fullDependencies;
        for (const auto& resourceId : dependencies) {
            fullDependencies[resourceId] = New<TResourceDescription>();
        }
        spec->Dependencies = std::move(fullDependencies);
        return spec;
    }

    TResourceSpecPtr BuildPreloadRequiredSlowResourceSpec()
    {
        auto spec = BuildSlowResourceSpec();
        spec->PreloadRequired = true;
        return spec;
    }

    // A single computation that requires |resourceIds| on the worker, so a worker resource manager
    // eagerly loads the corresponding always_on resources.
    THashMap<TComputationId, TComputationSpecPtr> WorkerComputationRequiring(std::vector<TResourceId> resourceIds)
    {
        auto computationSpec = New<TComputationSpec>();
        for (const auto& resourceId : resourceIds) {
            auto description = New<TResourceDescription>();
            description->Worker = true;
            computationSpec->RequiredResourceIds[resourceId] = std::move(description);
        }
        return {{"comp", std::move(computationSpec)}};
    }

    IResourceManagerPtr CreateManager(
        const THashMap<TResourceId, TResourceSpecPtr>& resources,
        IInvokerPtr invoker = nullptr,
        bool isController = false,
        THashMap<TComputationId, TComputationSpecPtr> computations = {},
        const THashMap<TResourceId, TResourceRevisionPtr>& targetRevisions = {},
        const THashMap<TResourceId, TResourceInstanceState>& predecessorInstanceStates = {})
    {
        auto context = New<TResourceManagerContext>();
        context->Invoker = invoker ? invoker : GetCurrentInvoker();
        context->Logger = Logger();
        context->StatusProfiler = CreateSyncStatusProfiler();
        context->IsController = isController;
        context->Computations = std::move(computations);
        return CreateResourceManager(
            std::move(context),
            resources,
            {},
            targetRevisions,
            predecessorInstanceStates);
    }

    TResourceSpecPtr BuildRevisionAwareResourceSpec()
    {
        auto spec = New<TResourceSpec>();
        spec->ResourceClassName = TypeName<TRevisionAwareResource>();
        return spec;
    }

    static TResourceRevisionPtr MakeRevision(i64 revisionId, TStringBuf specYson)
    {
        auto revision = New<TResourceRevision>();
        revision->RevisionId = revisionId;
        revision->Spec = ConvertToNode(TYsonStringBuf(specYson));
        return revision;
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_F(TResourceManagerTest, BasicBamboo)
{

    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["base_global"] = New<TResourceSpec>();
    resources["base_global"]->ResourceClassName = TypeName<TSharedVector>();
    resources["first"] = BuildTestResourceSpec("first", {});
    resources["second"] = BuildTestResourceSpec("second", {"first"});
    resources["third"] = BuildTestResourceSpec("third", {"second"});

    auto context = New<TResourceManagerContext>();
    context->Invoker = GetCurrentInvoker();
    context->Logger = Logger();
    context->StatusProfiler = CreateSyncStatusProfiler();
    auto resourceManager = CreateResourceManager(std::move(context), resources, {});

    WaitFor(resourceManager->Load("base_global")).ThrowOnError();

    const auto base = resourceManager->Get("base_global")->As<TSharedVector>();

    WaitFor(resourceManager->Load("first")).ThrowOnError();
    ASSERT_EQ(base->GetItems(), std::vector<std::string>({"first"}));

    WaitFor(resourceManager->Load("second")).ThrowOnError();
    ASSERT_EQ(base->GetItems(), std::vector<std::string>({"first", "second"}));

    WaitFor(resourceManager->Load("third")).ThrowOnError();
    ASSERT_EQ(base->GetItems(), std::vector<std::string>({"first", "second", "third"}));
}

TEST_F(TResourceManagerTest, MultipleDependencies)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["base_global"] = New<TResourceSpec>();
    resources["base_global"]->ResourceClassName = TypeName<TSharedVector>();
    resources["first"] = BuildTestResourceSpec("first", {});
    resources["second"] = BuildTestResourceSpec("second", {});
    resources["third"] = BuildTestResourceSpec("third", {"first", "second"});
    resources["fourth"] = BuildTestResourceSpec("third", {"third"});

    auto context = New<TResourceManagerContext>();
    context->Invoker = GetCurrentInvoker();
    context->Logger = Logger();
    context->StatusProfiler = CreateSyncStatusProfiler();
    auto resourceManager = CreateResourceManager(std::move(context), resources, {});

    WaitFor(resourceManager->Load("fourth")).ThrowOnError();
    WaitFor(resourceManager->Load("fourth")).ThrowOnError();

    auto items = resourceManager->Get("base_global")->As<TSharedVector>()->GetItems();
    EXPECT_TRUE(IsBefore("first", "third", items));
    EXPECT_TRUE(IsBefore("second", "third", items));
    EXPECT_TRUE(IsBefore("third", "fourth", items));
}

TEST_F(TResourceManagerTest, AsThrows)
{
    auto context = New<TResourceContext>();
    context->ResourceSpec = New<TResourceSpec>();
    auto dynamicContext = New<TDynamicResourceContext>();
    auto resource = New<TSharedVector>(std::move(context), std::move(dynamicContext));

    EXPECT_THROW(
        resource->As<TTestResource>(),
        NYT::TErrorException);
}

TEST_F(TResourceManagerTest, ReconfigureBasic)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildReconfigurableResourceSpec();

    auto context = New<TResourceManagerContext>();
    context->Invoker = GetCurrentInvoker();
    context->Logger = Logger();
    context->StatusProfiler = CreateSyncStatusProfiler();
    auto resourceManager = CreateResourceManager(std::move(context), resources, {});

    WaitFor(resourceManager->Load("res")).ThrowOnError();

    auto resource = resourceManager->Get("res")->As<TReconfigurableResource>();
    ASSERT_EQ(resource->GetReconfigureCount(), 0);

    // Reconfigure with a new dynamic spec.
    THashMap<TResourceId, TDynamicResourceSpecPtr> newDynamicSpecs;
    newDynamicSpecs["res"] = BuildDynamicResourceSpec("value1");

    resourceManager->Reconfigure(newDynamicSpecs, /*targetRevisions*/ {});

    ASSERT_EQ(resource->GetReconfigureCount(), 1);
}

TEST_F(TResourceManagerTest, ReconfigureIsolatesResourceErrors)
{
    auto manager = CreateManager({
        {"first", BuildReconfigurableResourceSpec()},
        {"second", BuildReconfigurableResourceSpec()},
    });
    int attempts = 0;
    for (const auto& id : {TResourceId("first"), TResourceId("second")}) {
        manager->Get(id)->SubscribeReconfigured(BIND([&] (const TDynamicResourceContextPtr&) {
            ++attempts;
            THROW_ERROR_EXCEPTION("Reconfiguration failed");
        }));
    }

    THashMap<TResourceId, TDynamicResourceSpecPtr> specs{
        {"first", BuildDynamicResourceSpec("updated")},
        {"second", BuildDynamicResourceSpec("updated")},
    };
    EXPECT_NO_THROW(manager->Reconfigure(specs, /*targetRevisions*/ {}));
    EXPECT_EQ(attempts, 2);
}

TEST_F(TResourceManagerTest, ReconfigureSkipsUnchangedSpec)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildReconfigurableResourceSpec();

    auto context = New<TResourceManagerContext>();
    context->Invoker = GetCurrentInvoker();
    context->Logger = Logger();
    context->StatusProfiler = CreateSyncStatusProfiler();
    auto resourceManager = CreateResourceManager(std::move(context), resources, {});

    WaitFor(resourceManager->Load("res")).ThrowOnError();

    auto resource = resourceManager->Get("res")->As<TReconfigurableResource>();
    ASSERT_EQ(resource->GetReconfigureCount(), 0);

    // Initial reconfigure.
    THashMap<TResourceId, TDynamicResourceSpecPtr> dynamicSpecs;
    dynamicSpecs["res"] = BuildDynamicResourceSpec("value1");

    resourceManager->Reconfigure(dynamicSpecs, /*targetRevisions*/ {});

    ASSERT_EQ(resource->GetReconfigureCount(), 1);

    // Reconfigure with the same dynamic spec parameters — should be skipped.
    THashMap<TResourceId, TDynamicResourceSpecPtr> sameDynamicSpecs;
    sameDynamicSpecs["res"] = BuildDynamicResourceSpec("value1");

    resourceManager->Reconfigure(sameDynamicSpecs, /*targetRevisions*/ {});

    ASSERT_EQ(resource->GetReconfigureCount(), 1);
}

TEST_F(TResourceManagerTest, ReconfigureObservesDirectDynamicResourceFields)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildReconfigurableResourceSpec();
    auto resourceManager = CreateManager(resources);

    WaitFor(resourceManager->Load("res")).ThrowOnError();
    auto resource = resourceManager->Get("res")->As<TReconfigurableResource>();

    auto initial = BuildDynamicResourceSpec("value1");
    resourceManager->Reconfigure({{"res", initial}}, /*targetRevisions*/ {});
    ASSERT_EQ(resource->GetReconfigureCount(), 1);

    auto changedDirectField = BuildDynamicResourceSpec("value1");
    changedDirectField->FileProviderDiscoverPeriod = TDuration::Seconds(47);
    resourceManager->Reconfigure({{"res", changedDirectField}}, /*targetRevisions*/ {});
    ASSERT_EQ(resource->GetReconfigureCount(), 2);

    auto unchanged = BuildDynamicResourceSpec("value1");
    unchanged->FileProviderDiscoverPeriod = TDuration::Seconds(47);
    resourceManager->Reconfigure({{"res", unchanged}}, /*targetRevisions*/ {});
    ASSERT_EQ(resource->GetReconfigureCount(), 2);
}

TEST_F(TResourceManagerTest, ReconfigureSkipsUnknownResource)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildReconfigurableResourceSpec();

    auto context = New<TResourceManagerContext>();
    context->Invoker = GetCurrentInvoker();
    context->Logger = Logger();
    context->StatusProfiler = CreateSyncStatusProfiler();
    auto resourceManager = CreateResourceManager(std::move(context), resources, {});

    WaitFor(resourceManager->Load("res")).ThrowOnError();

    auto resource = resourceManager->Get("res")->As<TReconfigurableResource>();

    // Reconfigure with a dynamic spec for a non-existent resource — should be silently skipped.
    THashMap<TResourceId, TDynamicResourceSpecPtr> newDynamicSpecs;
    newDynamicSpecs["unknown_resource"] = BuildDynamicResourceSpec("value1");

    resourceManager->Reconfigure(newDynamicSpecs, /*targetRevisions*/ {});

    ASSERT_EQ(resource->GetReconfigureCount(), 0);
}

TEST_F(TResourceManagerTest, ReconfigureMultipleResources)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res1"] = BuildReconfigurableResourceSpec();
    resources["res2"] = BuildReconfigurableResourceSpec();

    auto context = New<TResourceManagerContext>();
    context->Invoker = GetCurrentInvoker();
    context->Logger = Logger();
    context->StatusProfiler = CreateSyncStatusProfiler();
    auto resourceManager = CreateResourceManager(std::move(context), resources, {});

    WaitFor(resourceManager->Load("res1")).ThrowOnError();
    WaitFor(resourceManager->Load("res2")).ThrowOnError();

    auto resource1 = resourceManager->Get("res1")->As<TReconfigurableResource>();
    auto resource2 = resourceManager->Get("res2")->As<TReconfigurableResource>();

    // Reconfigure both resources at once.
    THashMap<TResourceId, TDynamicResourceSpecPtr> newDynamicSpecs;
    newDynamicSpecs["res1"] = BuildDynamicResourceSpec("a");
    newDynamicSpecs["res2"] = BuildDynamicResourceSpec("b");

    resourceManager->Reconfigure(newDynamicSpecs, /*targetRevisions*/ {});

    ASSERT_EQ(resource1->GetReconfigureCount(), 1);
    ASSERT_EQ(resource2->GetReconfigureCount(), 1);
}

TEST_F(TResourceManagerTest, ReconfigureTriggersOnChangedSpec)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildReconfigurableResourceSpec();

    auto initialDynamicSpec = BuildDynamicResourceSpec("initial");

    auto context = New<TResourceManagerContext>();
    context->Invoker = GetCurrentInvoker();
    context->Logger = Logger();
    context->StatusProfiler = CreateSyncStatusProfiler();
    auto resourceManager = CreateResourceManager(std::move(context), resources, {});

    WaitFor(resourceManager->Load("res")).ThrowOnError();

    auto resource = resourceManager->Get("res")->As<TReconfigurableResource>();
    ASSERT_EQ(resource->GetReconfigureCount(), 0);

    // Reconfigure with a different value — should trigger reconfiguration.
    THashMap<TResourceId, TDynamicResourceSpecPtr> newDynamicSpecs;
    newDynamicSpecs["res"] = BuildDynamicResourceSpec("updated");

    resourceManager->Reconfigure(newDynamicSpecs, /*targetRevisions*/ {});

    ASSERT_EQ(resource->GetReconfigureCount(), 1);

    // Reconfigure again with the same updated value — should be skipped.
    THashMap<TResourceId, TDynamicResourceSpecPtr> sameDynamicSpecs;
    sameDynamicSpecs["res"] = BuildDynamicResourceSpec("updated");

    resourceManager->Reconfigure(sameDynamicSpecs, /*targetRevisions*/ {});

    ASSERT_EQ(resource->GetReconfigureCount(), 1);

    // Reconfigure with yet another value — should trigger again.
    THashMap<TResourceId, TDynamicResourceSpecPtr> anotherDynamicSpecs;
    anotherDynamicSpecs["res"] = BuildDynamicResourceSpec("updated_again");

    resourceManager->Reconfigure(anotherDynamicSpecs, /*targetRevisions*/ {});

    ASSERT_EQ(resource->GetReconfigureCount(), 2);
}

TEST_F(TResourceManagerTest, ReconfigurePartialUpdate)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res1"] = BuildReconfigurableResourceSpec();
    resources["res2"] = BuildReconfigurableResourceSpec();

    auto initialDynamicSpec = BuildDynamicResourceSpec("initial");

    auto context = New<TResourceManagerContext>();
    context->Invoker = GetCurrentInvoker();
    context->Logger = Logger();
    context->StatusProfiler = CreateSyncStatusProfiler();
    auto resourceManager = CreateResourceManager(std::move(context), resources, {});

    WaitFor(resourceManager->Load("res1")).ThrowOnError();
    WaitFor(resourceManager->Load("res2")).ThrowOnError();

    auto resource1 = resourceManager->Get("res1")->As<TReconfigurableResource>();
    auto resource2 = resourceManager->Get("res2")->As<TReconfigurableResource>();

    // Reconfigure only res1 with the same spec — should be skipped.
    // Reconfigure only res2 with a new spec — should trigger.
    THashMap<TResourceId, TDynamicResourceSpecPtr> newDynamicSpecs;
    newDynamicSpecs["res1"] = BuildDynamicResourceSpec("initial");
    newDynamicSpecs["res2"] = BuildDynamicResourceSpec("initial");

    resourceManager->Reconfigure(newDynamicSpecs, /*targetRevisions*/ {});

    ASSERT_EQ(resource1->GetReconfigureCount(), 1);
    ASSERT_EQ(resource2->GetReconfigureCount(), 1);

    newDynamicSpecs["res1"] = BuildDynamicResourceSpec("initial");
    newDynamicSpecs["res2"] = BuildDynamicResourceSpec("new_value");

    resourceManager->Reconfigure(newDynamicSpecs, /*targetRevisions*/ {});

    ASSERT_EQ(resource1->GetReconfigureCount(), 1);
    ASSERT_EQ(resource2->GetReconfigureCount(), 2);
}

TEST_F(TResourceManagerTest, ReconfigureWithFailedResource)
{
    // Use a non-existent resource class name to trigger TFailedResource creation.
    auto failedSpec = New<TResourceSpec>();
    failedSpec->ResourceClassName = "NonExistentResourceClass";

    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["failed_res"] = failedSpec;

    auto context = New<TResourceManagerContext>();
    context->Invoker = GetCurrentInvoker();
    context->Logger = Logger();
    context->StatusProfiler = CreateSyncStatusProfiler();
    auto resourceManager = CreateResourceManager(std::move(context), resources, {});

    // Reconfigure with a dynamic spec for the failed resource — should not throw.
    THashMap<TResourceId, TDynamicResourceSpecPtr> newDynamicSpecs;
    newDynamicSpecs["failed_res"] = BuildDynamicResourceSpec("value1");

    EXPECT_NO_THROW(resourceManager->Reconfigure(newDynamicSpecs, /*targetRevisions*/ {}));
}

TEST_F(TResourceManagerTest, ReconfigureWithFailedAndReconfigurableResources)
{
    // Use a non-existent resource class name to trigger TFailedResource creation.
    auto failedSpec = New<TResourceSpec>();
    failedSpec->ResourceClassName = "NonExistentResourceClass";

    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["failed_res"] = failedSpec;
    resources["good_res"] = BuildReconfigurableResourceSpec();

    auto context = New<TResourceManagerContext>();
    context->Invoker = GetCurrentInvoker();
    context->Logger = Logger();
    context->StatusProfiler = CreateSyncStatusProfiler();
    auto resourceManager = CreateResourceManager(std::move(context), resources, {});

    WaitFor(resourceManager->Load("good_res")).ThrowOnError();

    auto goodResource = resourceManager->Get("good_res")->As<TReconfigurableResource>();
    ASSERT_EQ(goodResource->GetReconfigureCount(), 0);

    // Reconfigure both resources — should not throw.
    THashMap<TResourceId, TDynamicResourceSpecPtr> newDynamicSpecs;
    newDynamicSpecs["failed_res"] = BuildDynamicResourceSpec("value1");
    newDynamicSpecs["good_res"] = BuildDynamicResourceSpec("value2");

    EXPECT_NO_THROW(resourceManager->Reconfigure(newDynamicSpecs, /*targetRevisions*/ {}));

    // Verify that the reconfigurable resource was successfully reconfigured.
    ASSERT_EQ(goodResource->GetReconfigureCount(), 1);
}

////////////////////////////////////////////////////////////////////////////////

// Posts a no-op closure to |invoker| and waits for it to complete.
// Because TActionQueue is a FIFO queue, this guarantees that all previously
// enqueued callbacks (e.g. Subscribe handlers) have already run by the time
// DrainInvoker returns.
void DrainInvoker(const IInvokerPtr& invoker)
{
    auto noop = BIND([] {
    });
    WaitFor(noop.AsyncVia(invoker).Run())
        .ThrowOnError();
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TResourceManagerTest, PreloadInitiallyEmpty)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildPreloadRequiredSlowResourceSpec();

    auto actionQueue = New<TActionQueue>();
    auto resourceManager = CreateManager(resources, actionQueue->GetInvoker());

    // Before any UpdatePreloadedResources call, GetPreloadedStates should be empty.
    EXPECT_TRUE(resourceManager->GetPreloadedStates().empty());
}

TEST_F(TResourceManagerTest, PreloadAddResource)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildPreloadRequiredSlowResourceSpec();

    auto actionQueue = New<TActionQueue>();
    auto resourceManager = CreateManager(resources, actionQueue->GetInvoker());

    // Add "res" to the preload set — state should become Preloading.
    resourceManager->UpdatePreloadedResources({"res"});

    auto states = resourceManager->GetPreloadedStates();
    ASSERT_EQ(states.size(), 1u);
    EXPECT_EQ(states.at("res"), EPreloadedResourceState::Preloading);

    TSlowResource::GetLastResource()->CompleteLoad();
    WaitFor(resourceManager->Load("res")).ThrowOnError();
    DrainInvoker(actionQueue->GetInvoker());
}

TEST_F(TResourceManagerTest, PreloadResourceBecomesPreloaded)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildPreloadRequiredSlowResourceSpec();

    auto actionQueue = New<TActionQueue>();
    auto resourceManager = CreateManager(resources, actionQueue->GetInvoker());

    resourceManager->UpdatePreloadedResources({"res"});

    // Capture the resource after starting preload via GetLastResource (avoids calling Get on a
    // preload-required resource that is not yet loaded).
    auto slowResource = TSlowResource::GetLastResource();

    // State should be Preloading while the load is in progress.
    {
        auto states = resourceManager->GetPreloadedStates();
        ASSERT_EQ(states.count("res"), 1u);
        EXPECT_EQ(states.at("res"), EPreloadedResourceState::Preloading);
    }

    // Get the load future (same future that UpdatePreloadedResources subscribed to).
    auto loadFuture = resourceManager->Load("res");

    // Complete the load — this resolves the promise inside TSlowResource.
    slowResource->CompleteLoad();

    // Wait for the load future to complete (runs the Apply callback on the invoker).
    WaitFor(loadFuture).ThrowOnError();

    // Drain the invoker once more so the Subscribe callback (which updates State) runs.
    DrainInvoker(actionQueue->GetInvoker());

    // State should now be Preloaded.
    auto states = resourceManager->GetPreloadedStates();
    ASSERT_EQ(states.count("res"), 1u);
    EXPECT_EQ(states.at("res"), EPreloadedResourceState::Preloaded);
}

TEST_F(TResourceManagerTest, PreloadFailedResourceDroppedFromStatus)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildPreloadRequiredSlowResourceSpec();

    auto actionQueue = New<TActionQueue>();
    auto resourceManager = CreateManager(resources, actionQueue->GetInvoker());

    resourceManager->UpdatePreloadedResources({"res"});

    // Capture the resource after starting preload via GetLastResource (avoids calling Get on a
    // preload-required resource that is not yet loaded).
    auto slowResource = TSlowResource::GetLastResource();

    // Get the load future.
    auto loadFuture = resourceManager->Load("res");

    // Fail the load.
    slowResource->FailLoad(TError("load failed"));

    // Wait for the load future to settle (it will carry the error).
    WaitUntilSet(loadFuture);

    // Drain the invoker so the Subscribe callback runs.
    DrainInvoker(actionQueue->GetInvoker());

    // On failure the entry should be dropped from PreloadStatus to allow retry.
    auto states = resourceManager->GetPreloadedStates();
    EXPECT_EQ(states.count("res"), 0u);
}

TEST_F(TResourceManagerTest, PreloadRetryAfterFailureCreatesNewIncarnation)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildPreloadRequiredSlowResourceSpec();

    auto actionQueue = New<TActionQueue>();
    auto resourceManager = CreateManager(resources, actionQueue->GetInvoker());

    resourceManager->UpdatePreloadedResources({"res"});
    auto firstResource = TSlowResource::GetLastResource();
    auto firstLoadFuture = resourceManager->Load("res");

    DrainInvoker(actionQueue->GetInvoker());
    ASSERT_TRUE(firstResource->IsLoadStarted());

    firstResource->FailLoad(TError("load failed"));
    WaitUntilSet(firstLoadFuture);
    DrainInvoker(actionQueue->GetInvoker());

    ASSERT_EQ(resourceManager->GetPreloadedStates().count("res"), 0u);

    resourceManager->UpdatePreloadedResources({"res"});
    auto secondLoadFuture = resourceManager->Load("res");
    ASSERT_FALSE(secondLoadFuture.IsSet())
        << "Failed preload retry must return a fresh pending load future";
    DrainInvoker(actionQueue->GetInvoker());

    auto secondResource = TSlowResource::GetLastResource();
    ASSERT_NE(firstResource->GetResourceInstanceId(), secondResource->GetResourceInstanceId())
        << "Failed preload retry must create a fresh resource incarnation";
    ASSERT_EQ(
        firstResource->GetResourceIncarnationGeneration() + 1,
        secondResource->GetResourceIncarnationGeneration());
    ASSERT_TRUE(secondResource->IsLoadStarted());

    secondResource->CompleteLoad();
    WaitFor(secondLoadFuture).ThrowOnError();
    DrainInvoker(actionQueue->GetInvoker());

    auto states = resourceManager->GetPreloadedStates();
    ASSERT_EQ(states.count("res"), 1u);
    EXPECT_EQ(states.at("res"), EPreloadedResourceState::Preloaded);
}

TEST_F(TResourceManagerTest, PreloadRemoveWhileLoading)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildPreloadRequiredSlowResourceSpec();

    auto actionQueue = New<TActionQueue>();
    auto resourceManager = CreateManager(resources, actionQueue->GetInvoker());

    resourceManager->UpdatePreloadedResources({"res"});

    // Capture the resource object after starting preload via GetLastResource.
    // It will be replaced when the resource is removed from the preload set.
    auto slowResource = TSlowResource::GetLastResource();

    // Remove "res" from the preload set while it is still loading.
    // This recreates the resource object, so Get("res") now returns a different instance.
    resourceManager->UpdatePreloadedResources({});

    // The entry should be gone immediately.
    EXPECT_TRUE(resourceManager->GetPreloadedStates().empty());

    // Complete the load on the original (now-orphaned) resource.
    // The Subscribe callback should be a no-op because Cancelled is set.
    slowResource->CompleteLoad();

    // Drain the invoker so the Subscribe callback runs.
    DrainInvoker(actionQueue->GetInvoker());

    // Still empty — the cancelled callback must not re-insert the entry.
    EXPECT_TRUE(resourceManager->GetPreloadedStates().empty());
}

TEST_F(TResourceManagerTest, PreloadRemoveRecreatesResource)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildPreloadRequiredSlowResourceSpec();

    auto actionQueue = New<TActionQueue>();
    auto resourceManager = CreateManager(resources, actionQueue->GetInvoker());

    resourceManager->UpdatePreloadedResources({"res"});
    // Capture the original resource via GetLastResource after preload started.
    auto originalResource = TSlowResource::GetLastResource();

    // Remove — should recreate the resource.
    resourceManager->UpdatePreloadedResources({});

    // After removal the resource is recreated; GetLastResource now returns the new instance.
    auto newResource = TSlowResource::GetLastResource();

    // The resource object must have been replaced.
    EXPECT_NE(originalResource.Get(), newResource.Get());

    originalResource->CompleteLoad();
    DrainInvoker(actionQueue->GetInvoker());
}

TEST_F(TResourceManagerTest, PreloadRecreationAdvancesIncarnationGeneration)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildPreloadRequiredSlowResourceSpec();

    auto actionQueue = New<TActionQueue>();
    auto resourceManager = CreateManager(resources, actionQueue->GetInvoker());

    auto firstResource = TSlowResource::GetLastResource();
    EXPECT_NE(firstResource->GetResourceInstanceId(), TResourceInstanceId{});
    EXPECT_EQ(0u, firstResource->GetResourceIncarnationGeneration());

    resourceManager->UpdatePreloadedResources({"res"});
    resourceManager->UpdatePreloadedResources({});
    auto secondResource = TSlowResource::GetLastResource();
    EXPECT_NE(firstResource->GetResourceInstanceId(), secondResource->GetResourceInstanceId());
    EXPECT_EQ(1u, secondResource->GetResourceIncarnationGeneration());

    resourceManager->UpdatePreloadedResources({"res"});
    resourceManager->UpdatePreloadedResources({});
    auto thirdResource = TSlowResource::GetLastResource();
    EXPECT_NE(secondResource->GetResourceInstanceId(), thirdResource->GetResourceInstanceId());
    EXPECT_EQ(2u, thirdResource->GetResourceIncarnationGeneration());

    firstResource->CompleteLoad();
    secondResource->CompleteLoad();
    DrainInvoker(actionQueue->GetInvoker());
}

TEST_F(TResourceManagerTest, ManagerRecreationAdvancesIncarnationGeneration)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildSlowResourceSpec();

    auto firstManager = CreateManager(resources);
    auto firstResource = TSlowResource::GetLastResource();
    auto firstStates = firstManager->GetResourceInstanceStates();

    auto secondManager = CreateManager(
        resources,
        /*invoker*/ nullptr,
        /*isController*/ false,
        /*computations*/ {},
        /*targetRevisions*/ {},
        firstStates);
    auto secondResource = TSlowResource::GetLastResource();

    EXPECT_NE(firstResource->GetResourceInstanceId(), secondResource->GetResourceInstanceId());
    EXPECT_EQ(1u, secondResource->GetResourceIncarnationGeneration());

    auto secondStates = secondManager->GetResourceInstanceStates();
    auto thirdManager = CreateManager(
        resources,
        /*invoker*/ nullptr,
        /*isController*/ false,
        /*computations*/ {},
        /*targetRevisions*/ {},
        secondStates);
    auto thirdResource = TSlowResource::GetLastResource();
    EXPECT_EQ(2u, thirdResource->GetResourceIncarnationGeneration());
}

TEST_F(TResourceManagerTest, ManagerRecreationPreservesRemovedResourceGeneration)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildSlowResourceSpec();

    auto firstManager = CreateManager(resources);
    auto firstStates = firstManager->GetResourceInstanceStates();

    auto secondManager = CreateManager(
        resources,
        /*invoker*/ nullptr,
        /*isController*/ false,
        /*computations*/ {},
        /*targetRevisions*/ {},
        firstStates);
    auto secondResource = TSlowResource::GetLastResource();
    auto secondStates = secondManager->GetResourceInstanceStates();

    auto emptyManager = CreateManager(
        /*resources*/ {},
        /*invoker*/ nullptr,
        /*isController*/ false,
        /*computations*/ {},
        /*targetRevisions*/ {},
        secondStates);
    auto retainedStates = emptyManager->GetResourceInstanceStates();
    ASSERT_EQ(1u, retainedStates.size());
    EXPECT_EQ(
        secondResource->GetResourceInstanceId(),
        GetOrCrash(retainedStates, TResourceId("res")).InstanceId);
    EXPECT_EQ(
        1u,
        GetOrCrash(retainedStates, TResourceId("res")).IncarnationGeneration);

    auto restoredManager = CreateManager(
        resources,
        /*invoker*/ nullptr,
        /*isController*/ false,
        /*computations*/ {},
        /*targetRevisions*/ {},
        retainedStates);
    auto restoredResource = TSlowResource::GetLastResource();
    EXPECT_NE(secondResource->GetResourceInstanceId(), restoredResource->GetResourceInstanceId());
    EXPECT_EQ(2u, restoredResource->GetResourceIncarnationGeneration());
}

TEST_F(TResourceManagerTest, PreloadIdempotentUpdate)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildPreloadRequiredSlowResourceSpec();

    auto actionQueue = New<TActionQueue>();
    auto resourceManager = CreateManager(resources, actionQueue->GetInvoker());

    resourceManager->UpdatePreloadedResources({"res"});
    // Calling again with the same set should not create a second entry or restart loading.
    resourceManager->UpdatePreloadedResources({"res"});

    auto states = resourceManager->GetPreloadedStates();
    ASSERT_EQ(states.size(), 1u);
    EXPECT_EQ(states.at("res"), EPreloadedResourceState::Preloading);

    TSlowResource::GetLastResource()->CompleteLoad();
    WaitFor(resourceManager->Load("res")).ThrowOnError();
    DrainInvoker(actionQueue->GetInvoker());
}

TEST_F(TResourceManagerTest, PreloadMultipleResources)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res1"] = BuildPreloadRequiredSlowResourceSpec();
    resources["res2"] = BuildPreloadRequiredSlowResourceSpec();

    auto actionQueue = New<TActionQueue>();
    auto resourceManager = CreateManager(resources, actionQueue->GetInvoker());

    resourceManager->UpdatePreloadedResources({"res1", "res2"});

    auto states = resourceManager->GetPreloadedStates();
    ASSERT_EQ(states.size(), 2u);
    EXPECT_EQ(states.at("res1"), EPreloadedResourceState::Preloading);
    EXPECT_EQ(states.at("res2"), EPreloadedResourceState::Preloading);

    // Complete res2 and wait for its load future.
    auto res2 = TSlowResource::GetLastResource();
    auto res2LoadFuture = resourceManager->Load("res2");
    res2->CompleteLoad();
    WaitFor(res2LoadFuture).ThrowOnError();

    // Drain the invoker so the Subscribe callback for res1 runs.
    DrainInvoker(actionQueue->GetInvoker());

    states = resourceManager->GetPreloadedStates();
    EXPECT_EQ(states.at("res1"), EPreloadedResourceState::Preloading);
    EXPECT_EQ(states.at("res2"), EPreloadedResourceState::Preloaded);

    TSlowResource::GetById("res1")->CompleteLoad();
    WaitFor(resourceManager->Load("res1")).ThrowOnError();
    DrainInvoker(actionQueue->GetInvoker());
}

////////////////////////////////////////////////////////////////////////////////

// Tests that Get() and Load() throw for preload-required resources that are not yet loaded.

TEST_F(TResourceManagerTest, GetThrowsForPreloadRequiredNotStarted)
{
    // Resource has PreloadRequired=true but UpdatePreloadedResources was never called.
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildPreloadRequiredSlowResourceSpec();

    auto actionQueue = New<TActionQueue>();
    auto resourceManager = CreateManager(resources, actionQueue->GetInvoker());

    EXPECT_THROW(resourceManager->Get("res"), NYT::TErrorException);
}

TEST_F(TResourceManagerTest, GetThrowsForPreloadRequiredNotLoaded)
{
    // Resource has PreloadRequired=true and UpdatePreloadedResources was called,
    // but the load has not completed yet (still Preloading).
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildPreloadRequiredSlowResourceSpec();

    auto actionQueue = New<TActionQueue>();
    auto resourceManager = CreateManager(resources, actionQueue->GetInvoker());

    resourceManager->UpdatePreloadedResources({"res"});

    // State is Preloading — Get must throw.
    EXPECT_THROW(resourceManager->Get("res"), NYT::TErrorException);

    TSlowResource::GetLastResource()->CompleteLoad();
    WaitFor(resourceManager->Load("res")).ThrowOnError();
    DrainInvoker(actionQueue->GetInvoker());
}

TEST_F(TResourceManagerTest, LoadThrowsForPreloadRequiredNotStarted)
{
    // Resource has PreloadRequired=true but UpdatePreloadedResources was never called.
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildPreloadRequiredSlowResourceSpec();

    auto actionQueue = New<TActionQueue>();
    auto resourceManager = CreateManager(resources, actionQueue->GetInvoker());

    EXPECT_THROW(std::ignore = resourceManager->Load("res"), NYT::TErrorException);
}

TEST_F(TResourceManagerTest, LoadSuccessForPreloadRequiredNotLoaded)
{
    // Resource has PreloadRequired=true and UpdatePreloadedResources was called,
    // but the load has not completed yet (still Preloading).
    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildPreloadRequiredSlowResourceSpec();

    auto actionQueue = New<TActionQueue>();
    auto resourceManager = CreateManager(resources, actionQueue->GetInvoker());

    resourceManager->UpdatePreloadedResources({"res"});

    // State is Preloading — Load returns non ready future.
    auto future = resourceManager->Load("res");
    EXPECT_FALSE(future.IsSet());

    TSlowResource::GetLastResource()->CompleteLoad();
    WaitFor(future).ThrowOnError();
    DrainInvoker(actionQueue->GetInvoker());
}

//! An always-on resource required by a computation is Load'ed eagerly at manager construction,
//! without anyone calling Load() or scheduling a preload -- it stays loaded independent of jobs.
TEST_F(TResourceManagerTest, AlwaysOnResourceIsLoadedEagerly)
{
    THashMap<TResourceId, TResourceSpecPtr> resources;
    auto spec = BuildSlowResourceSpec();
    spec->AlwaysOn = true;
    resources["always"] = spec;

    auto resourceManager = CreateManager(
        resources,
        /*invoker*/ nullptr,
        /*isController*/ false,
        WorkerComputationRequiring({"always"}));

    // Pump the current invoker so the eagerly-scheduled load actually runs.
    WaitFor(BIND([] {
    }).AsyncVia(GetCurrentInvoker())
            .Run())
        .ThrowOnError();

    auto resource = TSlowResource::GetLastResource();
    ASSERT_TRUE(resource);
    EXPECT_TRUE(resource->IsLoadStarted());

    resource->CompleteLoad();
    WaitFor(resourceManager->Load("always")).ThrowOnError();
}

//! An always_on resource's eager-load is scoped by the units on which some computation requires it
//! (derived from the computations' required_resource_ids, not from the resource spec):
//!  - "worker_only": required by a computation on the worker only -> loads on a worker manager but
//!    NOT on a controller manager;
//!  - "both": required on both units -> loads on both;
//!  - "unreferenced": referenced by no computation -> loads on neither unit.
TEST_F(TResourceManagerTest, AlwaysOnRespectsUnitScope)
{
    auto buildResources = [] {
        auto makeAlwaysOn = [] {
            auto spec = New<TResourceSpec>();
            spec->ResourceClassName = TypeName<TSlowResource>();
            spec->AlwaysOn = true;
            return spec;
        };
        THashMap<TResourceId, TResourceSpecPtr> resources;
        resources["worker_only"] = makeAlwaysOn();
        resources["both"] = makeAlwaysOn();
        resources["unreferenced"] = makeAlwaysOn();
        return resources;
    };

    // One computation requires "worker_only" on the worker only and "both" on both units;
    // "unreferenced" is required by no computation.
    THashMap<TComputationId, TComputationSpecPtr> computations;
    {
        auto computationSpec = New<TComputationSpec>();

        auto workerOnly = New<TResourceDescription>();
        workerOnly->Worker = true;
        workerOnly->Controller = false;
        computationSpec->RequiredResourceIds["worker_only"] = workerOnly;

        auto both = New<TResourceDescription>();
        both->Worker = true;
        both->Controller = true;
        computationSpec->RequiredResourceIds["both"] = both;

        computations["comp"] = computationSpec;
    }

    // Worker manager: worker_only and both load (required on the worker); unreferenced does not
    // (no computation requires it).
    {
        auto actionQueue = New<TActionQueue>();
        auto resourceManager = CreateManager(
            buildResources(),
            actionQueue->GetInvoker(),
            /*isController*/ false,
            computations);
        DrainInvoker(actionQueue->GetInvoker());

        auto workerOnly = TSlowResource::GetById("worker_only");
        auto both = TSlowResource::GetById("both");
        auto unreferenced = TSlowResource::GetById("unreferenced");
        ASSERT_TRUE(workerOnly);
        ASSERT_TRUE(both);
        ASSERT_TRUE(unreferenced);
        EXPECT_TRUE(workerOnly->IsLoadStarted());
        EXPECT_TRUE(both->IsLoadStarted());
        EXPECT_FALSE(unreferenced->IsLoadStarted());

        workerOnly->CompleteLoad();
        both->CompleteLoad();
        WaitFor(resourceManager->Load("worker_only")).ThrowOnError();
        WaitFor(resourceManager->Load("both")).ThrowOnError();
    }

    // Controller manager: only both loads -- worker_only is required only on the worker and
    // unreferenced by no computation.
    {
        auto actionQueue = New<TActionQueue>();
        auto resourceManager = CreateManager(
            buildResources(),
            actionQueue->GetInvoker(),
            /*isController*/ true,
            computations);
        DrainInvoker(actionQueue->GetInvoker());

        auto workerOnly = TSlowResource::GetById("worker_only");
        auto both = TSlowResource::GetById("both");
        auto unreferenced = TSlowResource::GetById("unreferenced");
        ASSERT_TRUE(workerOnly);
        ASSERT_TRUE(both);
        ASSERT_TRUE(unreferenced);
        EXPECT_FALSE(workerOnly->IsLoadStarted());
        EXPECT_TRUE(both->IsLoadStarted());
        EXPECT_FALSE(unreferenced->IsLoadStarted());

        both->CompleteLoad();
        WaitFor(resourceManager->Load("both")).ThrowOnError();
    }
}

//! LoadRequiredResources({}) resolves only once every always-on resource has finished loading.
TEST_F(TResourceManagerTest, FailedLoadStartsAfreshOnNextLoad)
{
    auto actionQueue = New<TActionQueue>();

    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["res"] = BuildSlowResourceSpec();
    auto resourceManager = CreateManager(resources, actionQueue->GetInvoker());

    auto firstLoad = resourceManager->Load("res");
    DrainInvoker(actionQueue->GetInvoker());
    auto first = TSlowResource::GetById("res");
    ASSERT_TRUE(first);
    first->FailLoad(TError("File is not delivered yet"));
    EXPECT_FALSE(WaitFor(firstLoad).IsOK());

    // The next load replaces the failed resource object and runs on the new one.
    auto secondLoad = resourceManager->Load("res");
    DrainInvoker(actionQueue->GetInvoker());
    auto second = TSlowResource::GetById("res");
    ASSERT_TRUE(second);
    EXPECT_NE(first, second);
    EXPECT_TRUE(second->IsLoadStarted());

    second->CompleteLoad();
    WaitFor(secondLoad).ThrowOnError();
    EXPECT_EQ(resourceManager->Get("res").Get(), static_cast<IResource*>(second.Get()));
}

TEST_F(TResourceManagerTest, StoppedDependencyIsReloadedWithItsDependent)
{
    auto dependencySpec = New<TResourceSpec>();
    dependencySpec->ResourceClassName = TypeName<TSharedVector>();
    auto manager = CreateManager({
        {"base_global", dependencySpec},
        {"main", BuildTestResourceSpec("main", {})},
    });
    WaitFor(manager->Load("main")).ThrowOnError();

    auto dependency = manager->Get("base_global")->As<TSharedVector>();
    auto dependent = manager->Get("main");
    dependency->Stop(TError("Background failure"));

    WaitFor(manager->Load("main")).ThrowOnError();
    auto replacement = manager->Get("base_global")->As<TSharedVector>();
    EXPECT_NE(dependency, replacement);
    EXPECT_NE(dependent, manager->Get("main"));
    EXPECT_EQ(replacement->GetItems(), std::vector<std::string>({"main"}));
}

TEST_F(TResourceManagerTest, StoppedPreloadIsUnavailableUntilItsReplacementLoads)
{
    auto queue = New<TActionQueue>();
    auto manager = CreateManager({{"res", BuildPreloadRequiredSlowResourceSpec()}}, queue->GetInvoker());
    manager->UpdatePreloadedResources({"res"});
    TSlowResource::GetById("res")->CompleteLoad();
    WaitFor(manager->Load("res")).ThrowOnError();
    DrainInvoker(queue->GetInvoker());

    manager->Get("res")->Stop(TError("Background failure"));
    auto load = manager->Load("res");
    ASSERT_EQ(manager->GetPreloadedStates().at("res"), EPreloadedResourceState::Preloading);
    EXPECT_THROW(manager->Get("res"), TErrorException);

    TSlowResource::GetById("res")->CompleteLoad();
    WaitFor(load).ThrowOnError();
    DrainInvoker(queue->GetInvoker());
    EXPECT_EQ(manager->GetPreloadedStates().at("res"), EPreloadedResourceState::Preloaded);
    EXPECT_NO_THROW(manager->Get("res"));
}

TEST_F(TResourceManagerTest, FailedDependentPreloadRestartsItsStoppedPreloadedDependency)
{
    auto queue = New<TActionQueue>();
    auto manager = CreateManager({
            {"dep", BuildPreloadRequiredSlowResourceSpec()},
            {"main", BuildSlowResourceSpec({"dep"})},
                                 },
        queue->GetInvoker());
    manager->UpdatePreloadedResources({"dep"});
    auto dependency = TSlowResource::GetById("dep");
    dependency->CompleteLoad();
    WaitFor(manager->Load("dep")).ThrowOnError();
    DrainInvoker(queue->GetInvoker());

    manager->UpdatePreloadedResources({"dep", "main"});
    auto load = manager->Load("main");
    WaitFor(TSlowResource::GetById("main")->GetLoadStartedFuture()).ThrowOnError();
    dependency->Stop(TError("Background failure"));
    ASSERT_FALSE(WaitFor(load).IsOK());
    DrainInvoker(queue->GetInvoker());

    auto states = manager->GetPreloadedStates();
    EXPECT_FALSE(states.contains("main"));
    ASSERT_EQ(states.at("dep"), EPreloadedResourceState::Preloading);
    EXPECT_THROW(manager->Get("dep"), TErrorException);
    auto replacement = TSlowResource::GetById("dep");
    ASSERT_NE(dependency, replacement);
    replacement->CompleteLoad();
    WaitFor(manager->Load("dep")).ThrowOnError();
    DrainInvoker(queue->GetInvoker());
    EXPECT_EQ(manager->GetPreloadedStates().at("dep"), EPreloadedResourceState::Preloaded);
}

TEST_F(TResourceManagerTest, ControllerKeepsFailedLoadUntilManagerRecreation)
{
    auto actionQueue = New<TActionQueue>();
    auto resourceManager = CreateManager(
        {{"res", BuildSlowResourceSpec()}},
        actionQueue->GetInvoker(),
        /*isController*/ true);

    auto futureLoaded = resourceManager->Load("res");
    DrainInvoker(actionQueue->GetInvoker());
    auto resource = TSlowResource::GetById("res");
    ASSERT_TRUE(resource);
    resource->FailLoad(TError(TErrorCode(12345), "Controller resource failed"));
    EXPECT_TRUE(WaitFor(futureLoaded).FindMatching(TErrorCode(12345)));
    EXPECT_TRUE(WaitFor(resourceManager->Load("res")).FindMatching(TErrorCode(12345)));
    EXPECT_EQ(resourceManager->Get("res").Get(), static_cast<IResource*>(resource.Get()));
}

TEST_F(TResourceManagerTest, SynchronouslyFailedLoadStartsAfreshOnNextLoad)
{
    // A resource of an unknown class fails its load synchronously on the current invoker.
    auto failedSpec = New<TResourceSpec>();
    failedSpec->ResourceClassName = "NonExistentResourceClass";
    auto resourceManager = CreateManager({{"res", failedSpec}});

    auto first = resourceManager->Get("res");
    EXPECT_FALSE(WaitFor(resourceManager->Load("res")).IsOK());
    EXPECT_FALSE(WaitFor(resourceManager->Load("res")).IsOK());
    EXPECT_NE(first, resourceManager->Get("res"));
}

TEST_F(TResourceManagerTest, FailedAlwaysOnLoadStartsAfreshOnNextLoadRequiredResources)
{
    auto actionQueue = New<TActionQueue>();

    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["a"] = BuildSlowResourceSpec(/*dependencies*/ {}, /*alwaysOn*/ true);
    auto resourceManager = CreateManager(
        resources,
        actionQueue->GetInvoker(),
        /*isController*/ false,
        WorkerComputationRequiring({"a"}));

    auto firstReady = resourceManager->LoadRequiredResources({});
    DrainInvoker(actionQueue->GetInvoker());
    auto first = TSlowResource::GetById("a");
    ASSERT_TRUE(first);
    first->FailLoad(TError("File is not delivered yet"));
    EXPECT_FALSE(WaitFor(firstReady).IsOK());

    auto secondReady = resourceManager->LoadRequiredResources({});
    DrainInvoker(actionQueue->GetInvoker());
    auto second = TSlowResource::GetById("a");
    ASSERT_TRUE(second);
    EXPECT_NE(first, second);
    EXPECT_TRUE(second->IsLoadStarted());
    EXPECT_FALSE(secondReady.IsSet());

    second->CompleteLoad();
    WaitFor(secondReady).ThrowOnError();
}

TEST_F(TResourceManagerTest, FailedDependencyLoadStartsAfreshWithDependent)
{
    auto actionQueue = New<TActionQueue>();

    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["dep"] = BuildSlowResourceSpec();
    resources["main"] = BuildSlowResourceSpec(/*dependencies*/ {"dep"});
    auto resourceManager = CreateManager(resources, actionQueue->GetInvoker());

    auto firstLoad = resourceManager->Load("main");
    DrainInvoker(actionQueue->GetInvoker());
    auto firstDep = TSlowResource::GetById("dep");
    auto firstMain = TSlowResource::GetById("main");
    ASSERT_TRUE(firstDep);
    ASSERT_TRUE(firstMain);
    firstDep->FailLoad(TError("File is not delivered yet"));
    EXPECT_FALSE(WaitFor(firstLoad).IsOK());
    EXPECT_FALSE(firstMain->IsLoadStarted());

    auto secondLoad = resourceManager->Load("main");
    DrainInvoker(actionQueue->GetInvoker());
    auto secondDep = TSlowResource::GetById("dep");
    auto secondMain = TSlowResource::GetById("main");
    ASSERT_TRUE(secondDep);
    ASSERT_TRUE(secondMain);
    EXPECT_NE(firstDep, secondDep);
    EXPECT_NE(firstMain, secondMain);
    EXPECT_TRUE(secondDep->IsLoadStarted());

    secondDep->CompleteLoad();
    WaitFor(secondMain->GetLoadStartedFuture().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    secondMain->CompleteLoad();
    WaitFor(secondLoad).ThrowOnError();
}

TEST_F(TResourceManagerTest, ReadyFutureAwaitsAllAlwaysOnLoads)
{
    auto actionQueue = New<TActionQueue>();

    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["a"] = BuildSlowResourceSpec(/*dependencies*/ {}, /*alwaysOn*/ true);
    resources["b"] = BuildSlowResourceSpec(/*dependencies*/ {}, /*alwaysOn*/ true);

    auto resourceManager = CreateManager(
        resources,
        actionQueue->GetInvoker(),
        /*isController*/ false,
        WorkerComputationRequiring({"a", "b"}));
    auto ready = resourceManager->LoadRequiredResources({});

    // Both always-on resources start loading eagerly, but neither has completed.
    DrainInvoker(actionQueue->GetInvoker());
    auto a = TSlowResource::GetById("a");
    auto b = TSlowResource::GetById("b");
    ASSERT_TRUE(a);
    ASSERT_TRUE(b);
    EXPECT_TRUE(a->IsLoadStarted());
    EXPECT_TRUE(b->IsLoadStarted());
    EXPECT_FALSE(ready.IsSet());

    // Completing just one load is not enough: LoadRequiredResources awaits all of them.
    a->CompleteLoad();
    DrainInvoker(actionQueue->GetInvoker());
    EXPECT_FALSE(ready.IsSet());

    // Once the last always-on load completes, the ready future resolves.
    b->CompleteLoad();
    WaitFor(ready).ThrowOnError();
    EXPECT_TRUE(ready.IsSet());
}

//! Two dependent always-on resources: the dependent waits for its dependency, and
//! LoadRequiredResources({}) resolves only after both have loaded.
TEST_F(TResourceManagerTest, ReadyFutureAwaitsDependentAlwaysOnLoads)
{
    auto actionQueue = New<TActionQueue>();

    THashMap<TResourceId, TResourceSpecPtr> resources;
    resources["dep"] = BuildSlowResourceSpec(/*dependencies*/ {}, /*alwaysOn*/ true);
    resources["main"] = BuildSlowResourceSpec(/*dependencies*/ {"dep"}, /*alwaysOn*/ true);

    auto resourceManager = CreateManager(
        resources,
        actionQueue->GetInvoker(),
        /*isController*/ false,
        WorkerComputationRequiring({"dep", "main"}));
    auto ready = resourceManager->LoadRequiredResources({});

    // The dependency starts loading; the dependent must wait for it.
    DrainInvoker(actionQueue->GetInvoker());
    auto dep = TSlowResource::GetById("dep");
    auto main = TSlowResource::GetById("main");
    ASSERT_TRUE(dep);
    ASSERT_TRUE(main);
    EXPECT_TRUE(dep->IsLoadStarted());
    EXPECT_FALSE(main->IsLoadStarted());
    EXPECT_FALSE(ready.IsSet());

    // Completing the dependency unblocks the dependent's load, but the ready future
    // still waits for the dependent itself.
    dep->CompleteLoad();
    WaitFor(main->GetLoadStartedFuture().WithTimeout(TDuration::Seconds(5)))
        .ThrowOnError();
    EXPECT_FALSE(ready.IsSet());

    main->CompleteLoad();
    WaitFor(ready).ThrowOnError();
    EXPECT_TRUE(ready.IsSet());
}

//! preload_required and always_on are mutually exclusive.
TEST_F(TResourceManagerTest, PreloadAndAlwaysOnAreMutuallyExclusive)
{
    auto yson = TYsonStringBuf("{resource_class_name=Foo; preload_required=%true; always_on=%true}");
    EXPECT_THROW(ConvertTo<NYT::NFlow::TResourceSpecPtr>(yson), NYT::TErrorException);
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TResourceManagerTest, TargetRevisionReachesResource)
{
    auto manager = CreateManager({{"res", BuildRevisionAwareResourceSpec()}});
    auto resource = manager->Get("res")->As<TRevisionAwareResource>();
    EXPECT_EQ(resource->GetReconfigureCount(), 0);
    EXPECT_EQ(resource->GetRevisionState().AppliedRevisionId, std::nullopt);

    manager->Reconfigure({}, {{"res", MakeRevision(1, "{value = 42}")}});

    EXPECT_EQ(resource->GetReconfigureCount(), 1);
    ASSERT_TRUE(resource->GetTargetRevision());
    EXPECT_EQ(resource->GetTargetRevision()->RevisionId, 1);
    EXPECT_EQ(resource->GetTargetRevision()->Spec->AsMap()->GetChildValueOrThrow<i64>("value"), 42);
    EXPECT_EQ(resource->GetRevisionState().AppliedRevisionId, std::optional<i64>(1));
}

TEST_F(TResourceManagerTest, TargetRevisionNotRedeliveredWhenIdUnchanged)
{
    auto manager = CreateManager({{"res", BuildRevisionAwareResourceSpec()}});
    auto resource = manager->Get("res")->As<TRevisionAwareResource>();

    manager->Reconfigure({}, {{"res", MakeRevision(1, "{value = 42}")}});
    manager->Reconfigure({}, {{"res", MakeRevision(1, "{value = 42}")}});

    EXPECT_EQ(resource->GetReconfigureCount(), 1);

    manager->Reconfigure({}, {{"res", MakeRevision(2, "{value = 43}")}});

    EXPECT_EQ(resource->GetReconfigureCount(), 2);
    EXPECT_EQ(resource->GetRevisionState().AppliedRevisionId, std::optional<i64>(2));
}

TEST_F(TResourceManagerTest, TargetRevisionAvailableAtConstruction)
{
    auto manager = CreateManager(
        {{"res", BuildRevisionAwareResourceSpec()}},
        /*invoker*/ nullptr,
        /*isController*/ false,
        /*computations*/ {},
        /*targetRevisions*/ {{"res", MakeRevision(7, "{value = 1}")}});
    auto resource = manager->Get("res")->As<TRevisionAwareResource>();

    EXPECT_EQ(resource->GetReconfigureCount(), 0);
    ASSERT_TRUE(resource->GetTargetRevision());
    EXPECT_EQ(resource->GetRevisionState().AppliedRevisionId, std::optional<i64>(7));

    // A redelivery of the embedded revision is a no-op.
    manager->Reconfigure({}, {{"res", MakeRevision(7, "{value = 1}")}});
    EXPECT_EQ(resource->GetReconfigureCount(), 0);
}

TEST_F(TResourceManagerTest, TargetRevisionRemovalDeliversNull)
{
    auto manager = CreateManager({{"res", BuildRevisionAwareResourceSpec()}});
    auto resource = manager->Get("res")->As<TRevisionAwareResource>();

    manager->Reconfigure({}, {{"res", MakeRevision(1, "{value = 42}")}});
    manager->Reconfigure({}, {});

    EXPECT_EQ(resource->GetReconfigureCount(), 2);
    EXPECT_FALSE(resource->GetTargetRevision());
    EXPECT_EQ(resource->GetRevisionState().AppliedRevisionId, std::nullopt);
}

TEST_F(TResourceManagerTest, AppliedRevisionReportedByResource)
{
    auto manager = CreateManager({{"res", BuildRevisionAwareResourceSpec()}});
    auto resource = manager->Get("res")->As<TRevisionAwareResource>();
    WaitFor(manager->Load("res")).ThrowOnError();

    manager->Reconfigure({}, {{"res", MakeRevision(3, "{value = 42}")}});
    resource->SetReportedRevisionId(2);

    // A slowly switching resource reports the applied id lagging behind the target one.
    auto statuses = manager->CollectResourceStatuses();
    ASSERT_TRUE(statuses.contains("res"));
    EXPECT_EQ(statuses["res"]->AppliedRevisionId, std::optional<i64>(2));
    EXPECT_EQ(statuses["res"]->TargetRevisionId, std::optional<i64>(3));
    EXPECT_EQ(statuses["res"]->ResourceInstanceId, resource->GetRevisionState().ResourceInstanceId);
    EXPECT_EQ(
        statuses["res"]->ResourceIncarnationGeneration,
        resource->GetRevisionState().ResourceIncarnationGeneration);
}

TEST_F(TResourceManagerTest, AppliedRevisionNotReportedForUnloadedResource)
{
    auto manager = CreateManager({{"res", BuildRevisionAwareResourceSpec()}});

    manager->Reconfigure({}, {{"res", MakeRevision(3, "{value = 42}")}});

    // The target is delivered to the constructed instance, but the resource was never
    // loaded, so it serves nothing and must not report an applied revision.
    EXPECT_FALSE(manager->CollectResourceStatuses().contains("res"));

    WaitFor(manager->Load("res")).ThrowOnError();

    auto statuses = manager->CollectResourceStatuses();
    ASSERT_TRUE(statuses.contains("res"));
    EXPECT_EQ(statuses["res"]->AppliedRevisionId, std::optional<i64>(3));
}

TEST_F(TResourceManagerTest, PlainResourceReportsNoRevision)
{
    auto manager = CreateManager({{"plain", BuildReconfigurableResourceSpec()}});
    auto resource = manager->Get("plain")->As<TReconfigurableResource>();
    WaitFor(manager->Load("plain")).ThrowOnError();

    manager->Reconfigure({}, {});

    EXPECT_EQ(resource->GetReconfigureCount(), 0);
    auto statuses = manager->CollectResourceStatuses();
    EXPECT_FALSE(statuses.contains("plain"));
}

std::optional<double> ReadResourceGauge(
    const NProfiling::TSolomonRegistryPtr& registry,
    const std::string& name,
    const std::string& resourceId)
{
    registry->ProcessRegistrations();
    registry->Collect();
    const auto dump = registry->DumpSensors();
    for (const auto& cube : dump.cubes()) {
        if (cube.name() != name) {
            continue;
        }
        for (const auto& projection : cube.projections()) {
            for (auto id : projection.tag_ids()) {
                const auto& tag = dump.tags(id);
                if (tag.key() == "resource" && tag.value() == resourceId && projection.has_gauge()) {
                    return projection.gauge();
                }
            }
        }
    }
    return std::nullopt;
}

std::optional<double> ReadResourceQueueSize(const NProfiling::TSolomonRegistryPtr& registry, const std::string& resourceId)
{
    return ReadResourceGauge(registry, "yt/test/resource/queue_size", resourceId);
}

IResourceManagerPtr CreateProfiledResourceManager(
    const NProfiling::TSolomonRegistryPtr& registry,
    const THashMap<TResourceId, TResourceSpecPtr>& resources,
    IInvokerPtr invoker = nullptr)
{
    auto context = New<TResourceManagerContext>();
    context->Invoker = invoker ? invoker : GetCurrentInvoker();
    context->Logger = Logger();
    context->StatusProfiler = CreateSyncStatusProfiler();
    context->Profiler = NProfiling::TProfiler(registry, "/test");
    return CreateResourceManager(std::move(context), resources, {});
}

TEST_F(TResourceManagerTest, FedQueueSizeExportedAsGauge)
{
    auto registry = New<NProfiling::TSolomonRegistry>();
    registry->SetWindowSize(12);
    auto manager = CreateProfiledResourceManager(
        registry,
        {
            {"fed", BuildReconfigurableResourceSpec()},
            {"silent", BuildReconfigurableResourceSpec()},
        });
    // Only a loaded resource feeds its status.
    WaitFor(manager->Load("fed")).ThrowOnError();

    manager->FeedStatus("fed", 5, 0);
    manager->FeedStatus("fed", 2, 3);
    EXPECT_EQ(ReadResourceQueueSize(registry, "fed"), std::optional<double>(4));

    // A loaded resource keeps its sensor with an empty queue.
    manager->FeedStatus("fed", 0, 4);
    EXPECT_EQ(ReadResourceQueueSize(registry, "fed"), std::optional<double>(0));

    // A resource that never reports its queue gets no sensor.
    EXPECT_EQ(ReadResourceQueueSize(registry, "silent"), std::nullopt);
}

TEST_F(TResourceManagerTest, AssignedInstanceQueueSizeFollowsReplacement)
{
    auto registry = New<NProfiling::TSolomonRegistry>();
    registry->SetWindowSize(12);
    auto actionQueue = New<TActionQueue>();
    auto context = New<TResourceManagerContext>();
    context->Invoker = actionQueue->GetInvoker();
    context->StatusProfiler = CreateSyncStatusProfiler();
    context->Profiler = NProfiling::TProfiler(registry, "/test");
    auto manager = CreateResourceManager(context);
    THashMap<TResourceId, TResourceSpecPtr> specs{{"res", BuildReconfigurableResourceSpec()}};
    auto instance = New<TResourceInstance>();
    instance->ResourceId = TResourceId("res");
    instance->ResourceInstanceId = TResourceInstanceId(TGuid::Create());
    auto dynamicSpec = New<TResourceInstanceDynamicSpec>();
    auto id = instance->ResourceInstanceId;
    manager->ReconfigureInstances(specs, {{id, instance}}, {{id, dynamicSpec}});
    WaitFor(manager->Load(THashSet<TResourceInstanceId>{id})).ThrowOnError();

    manager->FeedStatus(id, 5, 0);
    manager->FeedStatus(id, 2, 3);
    EXPECT_EQ(ReadResourceQueueSize(registry, "res"), std::optional<double>(4));
    manager->FeedStatus(id, 0, 4);
    EXPECT_EQ(ReadResourceQueueSize(registry, "res"), std::optional<double>(0));
    manager->FeedStatus(id, 7, 0);

    auto replacement = New<TResourceInstance>();
    replacement->ResourceId = instance->ResourceId;
    replacement->ResourceInstanceId = TResourceInstanceId(TGuid::Create());
    auto replacementId = replacement->ResourceInstanceId;
    manager->ReconfigureInstances(specs, {{replacementId, replacement}}, {{replacementId, dynamicSpec}});
    EXPECT_EQ(ReadResourceQueueSize(registry, "res"), std::nullopt);
    WaitFor(manager->Load(THashSet<TResourceInstanceId>{replacementId})).ThrowOnError();
    manager->FeedStatus(replacementId, 3, 1);
    manager->FeedStatus(id, 0, 7);
    EXPECT_EQ(ReadResourceQueueSize(registry, "res"), std::optional<double>(2));

    manager->ReconfigureInstances({}, {}, {});
    EXPECT_EQ(ReadResourceQueueSize(registry, "res"), std::nullopt);
    manager->FeedStatus(replacementId, 0, 2);
    EXPECT_EQ(ReadResourceQueueSize(registry, "res"), std::nullopt);
}

TEST_F(TResourceManagerTest, AssignedResourceExportsPreloadingAndPreloaded)
{
    auto registry = New<NProfiling::TSolomonRegistry>();
    registry->SetWindowSize(12);
    auto actionQueue = New<TActionQueue>();
    auto context = New<TResourceManagerContext>();
    context->Invoker = actionQueue->GetInvoker();
    context->StatusProfiler = CreateSyncStatusProfiler();
    context->Profiler = NProfiling::TProfiler(registry, "/test");
    auto manager = CreateResourceManager(context);

    THashMap<TResourceId, TResourceSpecPtr> specs{
        {"dep", BuildSlowResourceSpec()},
        {"res", BuildSlowResourceSpec({"dep"})},
    };
    specs.at("res")->PreloadRequired = true;
    auto dependency = New<TResourceInstance>();
    auto dependencyId = TResourceInstanceId(TGuid::Create());
    dependency->ResourceId = TResourceId("dep");
    dependency->ResourceInstanceId = dependencyId;
    auto instance = New<TResourceInstance>();
    instance->ResourceId = TResourceId("res");
    auto id = TResourceInstanceId(TGuid::Create());
    instance->ResourceInstanceId = id;
    THashMap<TResourceInstanceId, TResourceInstancePtr> instances{{id, instance}, {dependencyId, dependency}};
    auto regularSpec = New<TResourceInstanceDynamicSpec>();
    auto preloadSpec = New<TResourceInstanceDynamicSpec>();
    preloadSpec->Preload = true;

    auto readState = [&] (const std::string& state) {
        return ReadResourceGauge(registry, "yt/test/resource/" + state, "res");
    };

    manager->ReconfigureInstances(specs, instances, {{id, regularSpec}, {dependencyId, regularSpec}});
    EXPECT_EQ(readState("preloading"), std::nullopt);
    EXPECT_EQ(readState("preloaded"), std::nullopt);
    EXPECT_EQ(readState("preload_state"), std::nullopt);

    manager->ReconfigureInstances(specs, instances, {{id, preloadSpec}, {dependencyId, regularSpec}});
    auto dependencyResource = TSlowResource::GetById("dep");
    WaitFor(dependencyResource->GetLoadStartedFuture()).ThrowOnError();
    auto resource = TSlowResource::GetById("res");
    EXPECT_FALSE(resource->IsLoadStarted());
    EXPECT_EQ(readState("preloading"), std::optional<double>(1));
    EXPECT_EQ(readState("preloaded"), std::optional<double>(0));
    EXPECT_EQ(readState("preload_state"), std::optional<double>(1));

    dependencyResource->CompleteLoad();
    WaitFor(resource->GetLoadStartedFuture()).ThrowOnError();
    EXPECT_EQ(readState("preload_state"), std::optional<double>(1));
    resource->CompleteLoad();
    WaitFor(manager->Load(THashSet<TResourceInstanceId>{id})).ThrowOnError();
    manager->ReconfigureInstances(specs, instances, {{id, regularSpec}, {dependencyId, regularSpec}});
    EXPECT_EQ(readState("preloading"), std::optional<double>(0));
    EXPECT_EQ(readState("preloaded"), std::optional<double>(1));
    EXPECT_EQ(readState("preload_state"), std::optional<double>(2));

    manager->ReconfigureInstances({}, {}, {});
    EXPECT_EQ(readState("preloading"), std::nullopt);
    EXPECT_EQ(readState("preloaded"), std::nullopt);
    EXPECT_EQ(readState("preload_state"), std::nullopt);
}

TEST_F(TResourceManagerTest, DroppedPreloadLosesQueueSizeGaugeAfterDrain)
{
    auto registry = New<NProfiling::TSolomonRegistry>();
    registry->SetWindowSize(12);
    auto actionQueue = New<TActionQueue>();
    auto manager = CreateProfiledResourceManager(
        registry,
        {{"res", BuildPreloadRequiredSlowResourceSpec()}},
        actionQueue->GetInvoker());

    manager->UpdatePreloadedResources({"res"});
    auto resource = TSlowResource::GetLastResource();
    auto loadFuture = manager->Load("res");
    manager->FeedStatus("res", 5, 0);
    EXPECT_EQ(ReadResourceQueueSize(registry, "res"), std::optional<double>(5));

    // Requests of the dropped instance are still in flight.
    manager->UpdatePreloadedResources({});
    EXPECT_EQ(ReadResourceQueueSize(registry, "res"), std::optional<double>(5));

    manager->FeedStatus("res", 0, 2);
    EXPECT_EQ(ReadResourceQueueSize(registry, "res"), std::optional<double>(3));

    manager->FeedStatus("res", 0, 3);
    EXPECT_EQ(ReadResourceQueueSize(registry, "res"), std::nullopt);

    resource->CompleteLoad();
    EXPECT_FALSE(WaitFor(loadFuture).IsOK());
    DrainInvoker(actionQueue->GetInvoker());
}

TEST_F(TResourceManagerTest, DroppedPreloadWithEmptyQueueLosesQueueSizeGauge)
{
    auto registry = New<NProfiling::TSolomonRegistry>();
    registry->SetWindowSize(12);
    auto actionQueue = New<TActionQueue>();
    auto manager = CreateProfiledResourceManager(
        registry,
        {{"res", BuildPreloadRequiredSlowResourceSpec()}},
        actionQueue->GetInvoker());

    manager->UpdatePreloadedResources({"res"});
    auto firstResource = TSlowResource::GetLastResource();
    auto firstLoadFuture = manager->Load("res");
    manager->FeedStatus("res", 4, 4);
    EXPECT_EQ(ReadResourceQueueSize(registry, "res"), std::optional<double>(0));

    manager->UpdatePreloadedResources({});
    EXPECT_EQ(ReadResourceQueueSize(registry, "res"), std::nullopt);

    // A preload issued again brings the sensor back.
    manager->UpdatePreloadedResources({"res"});
    auto secondResource = TSlowResource::GetLastResource();
    auto secondLoadFuture = manager->Load("res");
    manager->FeedStatus("res", 1, 0);
    EXPECT_EQ(ReadResourceQueueSize(registry, "res"), std::optional<double>(1));

    firstResource->CompleteLoad();
    secondResource->CompleteLoad();
    EXPECT_FALSE(WaitFor(firstLoadFuture).IsOK());
    WaitFor(secondLoadFuture).ThrowOnError();
    DrainInvoker(actionQueue->GetInvoker());
}

TEST_F(TResourceManagerTest, ResourceContextPropagatesIsController)
{
    EXPECT_FALSE(New<TResourceContext>()->IsController);

    THashMap<TResourceId, TResourceSpecPtr> resources{
        {"res", BuildSlowResourceSpec()},
    };

    auto workerManager = CreateManager(resources, /*invoker*/ nullptr, /*isController*/ false);
    EXPECT_FALSE(workerManager->Get("res")->As<TSlowResource>()->IsController());

    auto controllerManager = CreateManager(resources, /*invoker*/ nullptr, /*isController*/ true);
    EXPECT_TRUE(controllerManager->Get("res")->As<TSlowResource>()->IsController());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NWorker
