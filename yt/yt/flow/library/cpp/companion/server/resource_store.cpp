#include "resource_store.h"

#include "private.h"

#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/resource.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/concurrency/bounded_concurrency_invoker.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/node.h>

namespace NYT::NFlow::NCompanionServer {

using namespace NCompanion;
using namespace NYTree;

constinit const auto Logger = CompanionServerLogger;

////////////////////////////////////////////////////////////////////////////////

namespace {

//! Key inside the resource spec's parameters naming the companion-side class;
//! mirrors TCompanionResourceParameters on the worker side.
constexpr TStringBuf CompanionResourceClassKey = "companion_resource_class";

template <class TArg>
TArg ParseArgument(const NYson::TYsonString& argument)
{
    THROW_ERROR_EXCEPTION_UNLESS(argument,
        "Resource command argument is required");
    return ConvertTo<TArg>(argument);
}

std::string ExtractCompanionResourceClass(const TResourceSpecPtr& spec)
{
    auto child = spec->Parameters
        ? spec->Parameters->FindChild(TString(CompanionResourceClassKey))
        : nullptr;
    THROW_ERROR_EXCEPTION_UNLESS(child,
        "Resource spec parameters do not name a companion resource class under key %Qv",
        CompanionResourceClassKey);
    return child->AsString()->GetValue();
}

TResourceCommandOutcome ErrorOutcome(TError error)
{
    return TResourceCommandOutcome{
        .Status = ECompanionResourceExecuteStatus::Error,
        .Error = std::move(error),
    };
}

TResourceCommandOutcome StaleIncarnationOutcome(
    const TResourceId& resourceId,
    const TResourceInstanceId& requestedIncarnationId,
    const TResourceInstanceId& currentIncarnationId)
{
    return TResourceCommandOutcome{
        .Status = ECompanionResourceExecuteStatus::StaleResourceIncarnation,
        .Error = TError(
            "Resource %Qv incarnation %v is stale; current incarnation is %v",
            resourceId,
            requestedIncarnationId,
            currentIncarnationId),
    };
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

bool TResourceStore::TEntry::IsActiveIncarnation() const
{
    YT_ASSERT_SPINLOCK_AFFINITY(Lock);
    return !Retired && ActiveIncarnationGeneration == IncarnationGeneration;
}

////////////////////////////////////////////////////////////////////////////////

TResourceStore::TResourceStore(
    THashSet<std::string> resourceClassNames,
    IInvokerPtr invoker,
    NProfiling::TProfiler profiler)
    : ResourceClassNames_(std::move(resourceClassNames))
    , Invoker_(std::move(invoker))
    , Profiler_(std::move(profiler))
{ }

TResourceStore::~TResourceStore()
{
    for (const auto& [resourceId, entry] : Entries_) {
        if (entry->Resource) {
            entry->Resource->GetCancelableContext()->Cancel(TError(NYT::EErrorCode::Canceled, "Resource instance stopped"));
        }
    }
}

TFuture<TResourceCommandOutcome> TResourceStore::Execute(
    const TResourceId& resourceId,
    ECompanionResourceCommand command,
    const NYson::TYsonString& argument)
{
    if (command != ECompanionResourceCommand::Init && command != ECompanionResourceCommand::Unload) {
        return MakeFuture(TResourceCommandOutcome{
            .Status = ECompanionResourceExecuteStatus::Unsupported,
            .Error = TError("Unsupported resource command %Qv", command),
        });
    }

    // Parse before admission: a malformed command must not interrupt a valid load.
    std::optional<TInitResourceCommandArg> init;
    TResourceInstanceId incarnationId;
    try {
        if (command == ECompanionResourceCommand::Init) {
            init = ParseArgument<TInitResourceCommandArg>(argument);
            incarnationId = init->IncarnationId;
        } else {
            incarnationId = ParseArgument<TUnloadResourceCommandArg>(argument).IncarnationId;
        }
    } catch (const std::exception& ex) {
        return MakeFuture(ErrorOutcome(TError(ex)));
    }

    auto entry = GetOrCreateEntry(resourceId);
    IResourcePtr loading;
    ui64 incarnationGeneration;
    {
        auto guard = Guard(entry->Lock);
        if (init) {
            // Generations are monotone within a companion process. Restarting
            // the worker also starts a fresh companion with an empty store.
            if (entry->HasIncarnation &&
                (init->IncarnationGeneration < entry->IncarnationGeneration ||
                    (init->IncarnationGeneration == entry->IncarnationGeneration && incarnationId != entry->IncarnationId) ||
                    (incarnationId == entry->IncarnationId && entry->Retired)))
            {
                return MakeFuture(StaleIncarnationOutcome(resourceId, incarnationId, entry->IncarnationId));
            }

            if (!entry->HasIncarnation || init->IncarnationGeneration > entry->IncarnationGeneration) {
                entry->HasIncarnation = true;
                entry->IncarnationId = incarnationId;
                entry->IncarnationGeneration = init->IncarnationGeneration;
                entry->Retired = false;
            }
        } else {
            if (entry->HasIncarnation && entry->IncarnationId != incarnationId) {
                return MakeFuture(TResourceCommandOutcome{});
            }

            // An unload before the first init leaves a tombstone.
            entry->HasIncarnation = true;
            entry->IncarnationId = incarnationId;
            entry->Retired = true;
        }

        incarnationGeneration = entry->IncarnationGeneration;
        if (entry->State == EResourceEntryState::Loading && !entry->IsActiveIncarnation()) {
            loading = entry->Resource;
        }
    }

    auto callback = init
        ? BIND(&TResourceStore::DoInit, MakeStrong(this), resourceId, entry, std::move(*init))
        : BIND(&TResourceStore::DoUnload, MakeStrong(this), resourceId, entry, incarnationId, incarnationGeneration);
    auto futureOutcome = callback.AsyncVia(entry->LifecycleInvoker)
        .Run();

    // #Stop can run user callbacks. Interrupt only the instance observed
    // under the lock; cleanup stays on the lifecycle invoker.
    if (loading) {
        loading->Stop();
    }

    // Admission may already have hidden the old instance. Canceling the
    // response must not skip the queued command that retires it.
    return futureOutcome.ToImmediatelyCancelable(/*propagateCancelation*/ false);
}

IResourcePtr TResourceStore::FindInitializedResource(
    const TCompanionResourceInstanceReference& reference) const
{
    auto entry = FindEntry(reference.ResourceId);
    if (!entry) {
        return nullptr;
    }
    IResourcePtr resource;
    {
        auto guard = Guard(entry->Lock);
        if (entry->State == EResourceEntryState::Initialized &&
            entry->IsActiveIncarnation() &&
            entry->IncarnationId == reference.IncarnationId &&
            entry->ConfigurationGeneration == reference.ConfigurationGeneration)
        {
            resource = entry->Resource;
        }
    }
    return resource && resource->GetStatus().Error.IsOK() ? resource : nullptr;
}

TResourceStore::TEntryPtr TResourceStore::FindEntry(const TResourceId& resourceId) const
{
    auto guard = Guard(Lock_);
    return GetOrDefault(Entries_, resourceId);
}

TResourceStore::TEntryPtr TResourceStore::GetOrCreateEntry(const TResourceId& resourceId)
{
    auto guard = Guard(Lock_);
    auto it = Entries_.find(resourceId);
    if (it == Entries_.end()) {
        auto entry = New<TEntry>();
        entry->LifecycleInvoker = NConcurrency::CreateBoundedConcurrencyInvoker(
            Invoker_,
            /*maxConcurrentInvocations*/ 1);
        it = EmplaceOrCrash(Entries_, resourceId, std::move(entry));
    }
    return it->second;
}

TResourceCommandOutcome TResourceStore::DoInit(
    TResourceId resourceId,
    TEntryPtr entry,
    const TInitResourceCommandArg& arg)
{
    try {
        TEntry::TAppliedSpecs incomingSpecs{
            .Spec = NYson::ConvertToYsonString(arg.Spec).ToString(),
            .DynamicSpec = NYson::ConvertToYsonString(arg.DynamicSpec).ToString(),
            .ResourceRevision = arg.ResourceRevision
                ? NYson::ConvertToYsonString(arg.ResourceRevision).ToString()
                : TString(),
        };

        IResourcePtr detached;
        bool newIncarnation;
        {
            auto guard = Guard(entry->Lock);
            // Retirement also fences retries queued behind the interrupted load.
            if (entry->Retired || entry->IncarnationGeneration != arg.IncarnationGeneration) {
                return StaleIncarnationOutcome(resourceId, arg.IncarnationId, entry->IncarnationId);
            }

            newIncarnation = entry->ActiveIncarnationGeneration != arg.IncarnationGeneration;
            if (newIncarnation) {
                detached = std::move(entry->Resource);
                entry->State = EResourceEntryState::Registered;
                entry->ActiveIncarnationGeneration = arg.IncarnationGeneration;
                entry->ConfigurationGeneration = 0;
            }
        }

        if (newIncarnation) {
            if (detached) {
                detached->Stop();
            }
            entry->ResetApplied();
            entry->ResetPending();
            YT_TLOG_INFO("Advancing companion resource incarnation")
                .With("ResourceId", resourceId)
                .With("IncarnationId", arg.IncarnationId)
                .With("IncarnationGeneration", arg.IncarnationGeneration)
                .With("ConfigurationGeneration", arg.ConfigurationGeneration);
            return InitializeCleanInstance(resourceId, entry, arg, incomingSpecs);
        }

        // Replaying an older dependency snapshot must not cancel an in-flight
        // revision switch by rebuilding the last applied generation.
        const auto latestGeneration = entry->PendingSpecs
            ? entry->PendingConfigurationGeneration
            : entry->ConfigurationGeneration;
        if (arg.ConfigurationGeneration < latestGeneration) {
            return entry->State == EResourceEntryState::Initialized
                ? TResourceCommandOutcome{}
                : TResourceCommandOutcome{
                    .Status = ECompanionResourceExecuteStatus::ResourceNotInitialized,
                    .Error = TError(
                        "Cannot initialize resource %Qv at generation %v while generation %v is %v",
                        resourceId,
                        arg.ConfigurationGeneration,
                        latestGeneration,
                        entry->PendingSpecs ? "pending" : "unavailable"),
                  };
        }

        if (entry->AppliedSpecs && entry->AppliedSpecs->Spec != incomingSpecs.Spec) {
            return ErrorOutcome(TError(
                "Static resource spec changed within resource %Qv incarnation %v",
                resourceId,
                arg.IncarnationId));
        }

        const bool dependencyReferencesChanged =
            arg.Dependencies != entry->DependencyReferences;

        // A reconfigure waiting for the hosted resource to reach its target
        // revision converges on retries of the very same init: re-poll the
        // cheap revision state instead of rebuilding the instance.
        if (entry->State == EResourceEntryState::Reconfiguring &&
            entry->PendingSpecs == incomingSpecs &&
            entry->PendingConfigurationGeneration == arg.ConfigurationGeneration &&
            !dependencyReferencesChanged)
        {
            return TryCommitReconfigure(resourceId, entry);
        }

        if (arg.ConfigurationGeneration == entry->ConfigurationGeneration) {
            // Conflicts are detectable only against successfully applied
            // specs; after a failed init there is nothing to conflict with
            // and the retry must be allowed to rebuild.
            if (entry->AppliedSpecs &&
                entry->AppliedSpecs->DynamicSpec != incomingSpecs.DynamicSpec)
            {
                return ErrorOutcome(TError(
                    "Resource %Qv incarnation %v has conflicting dynamic specs at "
                    "configuration generation %v",
                    resourceId,
                    arg.IncarnationId,
                    arg.ConfigurationGeneration));
            }
            if (entry->AppliedSpecs &&
                entry->AppliedSpecs->ResourceRevision != incomingSpecs.ResourceRevision)
            {
                return ErrorOutcome(TError(
                    "Resource %Qv incarnation %v has conflicting revisions at "
                    "configuration generation %v",
                    resourceId,
                    arg.IncarnationId,
                    arg.ConfigurationGeneration));
            }
            if (entry->State == EResourceEntryState::Initialized &&
                !dependencyReferencesChanged)
            {
                const auto status = entry->Resource->GetStatus();
                status.Error.ThrowOnError();
                return {};
            }
            return InitializeCleanInstance(resourceId, entry, arg, incomingSpecs);
        }

        if (dependencyReferencesChanged ||
            entry->State != EResourceEntryState::Initialized)
        {
            return InitializeCleanInstance(resourceId, entry, arg, incomingSpecs);
        }

        return ApplyReconfigure(resourceId, entry, arg, incomingSpecs);
    } catch (const std::exception& ex) {
        if (entry->Resource && !entry->Resource->GetStatus().Error.IsOK()) {
            IResourcePtr detached;
            {
                auto guard = Guard(entry->Lock);
                detached = std::move(entry->Resource);
                entry->State = EResourceEntryState::ReconfigureFailed;
            }
            entry->ResetPending();
        }
        YT_TLOG_WARNING("Companion resource init failed")
            .With("ResourceId", resourceId)
            .With(ex);
        return ErrorOutcome(TError(ex));
    }
}

TResourceCommandOutcome TResourceStore::DoUnload(
    TResourceId resourceId,
    TEntryPtr entry,
    TResourceInstanceId incarnationId,
    ui64 incarnationGeneration)
{
    IResourcePtr detached;
    std::optional<ui64> detachedIncarnationGeneration;
    {
        auto guard = Guard(entry->Lock);
        // A successor may already be admitted but not yet running.
        if (entry->ActiveIncarnationGeneration > incarnationGeneration) {
            return {};
        }
        entry->State = EResourceEntryState::Registered;
        detached = std::move(entry->Resource);
        detachedIncarnationGeneration = entry->ActiveIncarnationGeneration;
    }

    if (detached) {
        detached->Stop();
        YT_TLOG_INFO("Companion resource unloaded")
            .With("ResourceId", resourceId)
            .With("RequestedIncarnationId", incarnationId)
            .With("DetachedIncarnationGeneration", detachedIncarnationGeneration);
    }
    entry->ResetApplied();
    entry->ResetPending();
    return {};
}

IResourcePtr TResourceStore::CreateResourceInstance(
    const TResourceId& resourceId,
    const std::string& className,
    const TInitResourceCommandArg& arg) const
{
    // TResourceBase parses its parameters from the registry descriptor keyed
    // by the spec's resource_class_name, which on the wire names the
    // worker-side proxy class; substitute the companion-side class before
    // construction so the parameters parse against the hosted class.
    auto specNode = ConvertTo<IMapNodePtr>(arg.Spec);
    specNode->RemoveChild("resource_class_name");
    specNode->AddChild("resource_class_name", ConvertToNode(className));
    auto spec = ConvertTo<TResourceSpecPtr>(specNode);

    auto context = New<TResourceContext>();
    context->ResourceId = resourceId;
    context->ResourceInstanceId = arg.IncarnationId;
    context->ResourceIncarnationGeneration = arg.IncarnationGeneration;
    context->ResourceSpec = std::move(spec);
    // ResourceManager and PipelineAuthenticator stay null: a companion
    // process hosts no resource manager.
    context->Invoker = Invoker_;
    context->IsController = false;
    context->Logger = CompanionServerLogger().WithTag("Resource", resourceId);
    // One instance serves every job, so resource metrics are not tagged per job.
    context->Profiler = Profiler_.WithTag("resource", resourceId.Underlying());
    context->StatusProfiler = CreateSyncStatusProfiler(context->Logger);

    auto dynamicContext = New<TDynamicResourceContext>();
    dynamicContext->DynamicResourceSpec = arg.DynamicSpec;
    dynamicContext->TargetRevision = arg.ResourceRevision;

    return TRegistry::Get()->CreateResource(context, dynamicContext);
}

TResourceCommandOutcome TResourceStore::InitializeCleanInstance(
    const TResourceId& resourceId,
    const TEntryPtr& entry,
    const TInitResourceCommandArg& arg,
    const TEntry::TAppliedSpecs& incomingSpecs)
{
    auto className = ExtractCompanionResourceClass(arg.Spec);
    if (!ResourceClassNames_.contains(className)) {
        return TResourceCommandOutcome{
            .Status = ECompanionResourceExecuteStatus::ResourceNotFound,
            .Error = TError(
                "Companion has no factory for resource class %Qv; declare it via TPipeline::AddResource",
                className),
        };
    }

    IResourcePtr detached;
    {
        auto guard = Guard(entry->Lock);
        entry->State = EResourceEntryState::Registered;
        detached = std::move(entry->Resource);
    }
    if (detached) {
        detached->GetCancelableContext()->Cancel(TError(NYT::EErrorCode::Canceled, "Resource instance stopped"));
    }
    entry->ResetPending();

    THashMap<TResourceId, IResourcePtr> dependencies;
    std::vector<TResourceId> missingDependencyIds;
    for (const auto& reference : arg.Dependencies) {
        auto dependency = FindInitializedResource(reference);
        if (!dependency) {
            missingDependencyIds.push_back(reference.ResourceId);
            continue;
        }
        const auto& alias = reference.Alias ? *reference.Alias : reference.ResourceId;
        dependencies[alias] = std::move(dependency);
    }
    if (!missingDependencyIds.empty()) {
        return TResourceCommandOutcome{
            .Status = ECompanionResourceExecuteStatus::ResourceNotInitialized,
            .Error = TError(
                "Companion dependencies %v are not initialized for resource %Qv",
                missingDependencyIds,
                resourceId),
        };
    }

    auto resource = CreateResourceInstance(resourceId, className, arg);
    for (const auto& [_, dependency] : dependencies) {
        dependency->GetCancelableContext()->PropagateTo(resource->GetCancelableContext());
    }

    auto abortLoad = Finally([&] {
        {
            auto guard = Guard(entry->Lock);
            entry->Resource.Reset();
            entry->State = EResourceEntryState::Registered;
        }

        resource->Stop();
    });

    // Retirement can arrive during construction. Register the instance under
    // the same lock as admission, before calling #Load.
    {
        auto guard = Guard(entry->Lock);
        if (!entry->IsActiveIncarnation()) {
            return StaleIncarnationOutcome(resourceId, arg.IncarnationId, entry->IncarnationId);
        }
        entry->Resource = resource;
        entry->State = EResourceEntryState::Loading;
    }

    YT_TLOG_INFO("Loading companion resource")
        .With("ResourceId", resourceId)
        .With("ResourceClass", className)
        .With("IncarnationId", arg.IncarnationId)
        .With("ConfigurationGeneration", arg.ConfigurationGeneration);
    try {
        const auto status = resource->GetStatus();
        status.Error.ThrowOnError();
        auto futureLoaded = resource->Load(dependencies)
            .Apply(BIND([resource] (const TError& error) {
                // Keep the instance alive until its load acknowledges cancellation.
                Y_UNUSED(resource);
                error.ThrowOnError();
            }))
            .ToImmediatelyCancelable();
        resource->GetCancelableContext()->PropagateTo(futureLoaded);
        futureLoaded.Subscribe(BIND([weakResource = MakeWeak(resource)] (const TError& error) {
            if (!error.IsOK()) {
                if (auto resource = weakResource.Lock()) {
                    resource->GetCancelableContext()->Cancel(error);
                }
            }
        }));
        NConcurrency::WaitFor(futureLoaded)
            .ThrowOnError();
        const auto loadedStatus = resource->GetStatus();
        loadedStatus.Error.ThrowOnError();
    } catch (const std::exception& ex) {
        resource->Stop(TError(ex));
        throw;
    }

    entry->AppliedSpecs = incomingSpecs;
    entry->DependencyReferences = arg.Dependencies;
    {
        auto guard = Guard(entry->Lock);
        // A successful load can race with retirement before #Stop runs.
        if (!entry->IsActiveIncarnation()) {
            return StaleIncarnationOutcome(resourceId, arg.IncarnationId, entry->IncarnationId);
        }
        entry->ConfigurationGeneration = arg.ConfigurationGeneration;
        entry->State = EResourceEntryState::Initialized;
    }
    abortLoad.Release();
    YT_TLOG_INFO("Companion resource initialized")
        .With("ResourceId", resourceId)
        .With("IncarnationId", arg.IncarnationId)
        .With("ConfigurationGeneration", arg.ConfigurationGeneration);
    return {};
}

TResourceCommandOutcome TResourceStore::ApplyReconfigure(
    const TResourceId& resourceId,
    const TEntryPtr& entry,
    const TInitResourceCommandArg& arg,
    const TEntry::TAppliedSpecs& incomingSpecs)
{
    auto dynamicContext = New<TDynamicResourceContext>();
    dynamicContext->DynamicResourceSpec = arg.DynamicSpec;
    dynamicContext->TargetRevision = arg.ResourceRevision;
    {
        auto guard = Guard(entry->Lock);
        entry->State = EResourceEntryState::Reconfiguring;
    }
    try {
        entry->Resource->Reconfigure(dynamicContext);
        const auto status = entry->Resource->GetStatus();
        status.Error.ThrowOnError();
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Companion resource reconfigure failed")
            .With("ResourceId", resourceId)
            .With(ex);
        IResourcePtr detached;
        {
            auto guard = Guard(entry->Lock);
            detached = std::move(entry->Resource);
            entry->State = EResourceEntryState::ReconfigureFailed;
        }
        detached->GetCancelableContext()->Cancel(TError(ex));
        entry->ResetPending();
        return ErrorOutcome(TError(ex));
    }

    entry->PendingSpecs = incomingSpecs;
    entry->PendingConfigurationGeneration = arg.ConfigurationGeneration;
    entry->PendingTargetRevisionId = arg.ResourceRevision
        ? std::make_optional(arg.ResourceRevision->RevisionId)
        : std::nullopt;
    return TryCommitReconfigure(resourceId, entry);
}

TResourceCommandOutcome TResourceStore::TryCommitReconfigure(
    const TResourceId& resourceId,
    const TEntryPtr& entry)
{
    YT_VERIFY(entry->PendingSpecs);

    // By contract #IResource::Reconfigure may only hand the target revision to
    // an asynchronous switch and return while the applied revision still lags.
    // Publishing the generation before the switch completes would let a batch
    // carrying it pass the store fence while user code still sees the previous
    // revision.
    auto resourceStatus = entry->Resource->GetStatus();
    resourceStatus.Error.ThrowOnError();
    if (entry->PendingTargetRevisionId) {
        const auto& revisionState = resourceStatus.RevisionState;
        // Both ids empty means the instance does not track revisions at all,
        // so its switch is instant by contract.
        const bool tracksRevisions =
            revisionState.AppliedRevisionId || revisionState.TargetRevisionId;
        if (tracksRevisions &&
            revisionState.AppliedRevisionId != entry->PendingTargetRevisionId)
        {
            YT_TLOG_DEBUG("Companion resource is still switching to the target revision")
                .With("ResourceId", resourceId)
                .With("ConfigurationGeneration", entry->PendingConfigurationGeneration)
                .With("TargetRevisionId", entry->PendingTargetRevisionId)
                .With("AppliedRevisionId", revisionState.AppliedRevisionId);
            return TResourceCommandOutcome{
                .Status = ECompanionResourceExecuteStatus::ResourceNotInitialized,
                .Error = TError(
                    "Resource %Qv has not applied target revision %v yet",
                    resourceId,
                    *entry->PendingTargetRevisionId),
            };
        }
    }

    auto configurationGeneration = entry->PendingConfigurationGeneration;
    entry->AppliedSpecs = std::move(*entry->PendingSpecs);
    entry->ResetPending();
    {
        auto guard = Guard(entry->Lock);
        entry->ConfigurationGeneration = configurationGeneration;
        entry->State = EResourceEntryState::Initialized;
    }
    YT_TLOG_INFO("Companion resource reconfigured")
        .With("ResourceId", resourceId)
        .With("ConfigurationGeneration", configurationGeneration);
    return {};
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
