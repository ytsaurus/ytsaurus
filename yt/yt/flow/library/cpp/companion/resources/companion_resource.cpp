#include "companion_resource.h"

#include <yt/yt/flow/library/cpp/companion/client/companion_model.h>
#include <yt/yt/flow/library/cpp/companion/manager/companion_manager.h>

#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/backoff_strategy.h>
#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/ytree/convert.h>

#include <algorithm>

namespace NYT::NFlow::NCompanion {

////////////////////////////////////////////////////////////////////////////////

namespace {

class TCompanionResourceCommandException
    : public TErrorException
{
public:
    explicit TCompanionResourceCommandException(ECompanionResourceExecuteStatus status)
        : Status(status)
    { }

    const ECompanionResourceExecuteStatus Status;
};

//! Statuses that no retry of the same init can fix.
bool IsPermanentCommandStatus(ECompanionResourceExecuteStatus status)
{
    return status == ECompanionResourceExecuteStatus::ResourceNotFound ||
        status == ECompanionResourceExecuteStatus::Unsupported ||
        status == ECompanionResourceExecuteStatus::StaleResourceIncarnation;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void TCompanionResourceParameters::Register(TRegistrar registrar)
{
    registrar.Parameter("companion_resource_class", &TThis::CompanionResourceClass);
    // A non-positive period would make TPeriodicExecutor re-fire immediately,
    // turning the keep-alive into an unpaced init RPC loop.
    registrar.Parameter("keep_alive_interval", &TThis::KeepAliveInterval)
        .GreaterThan(TDuration::Zero())
        .Default(TDuration::Seconds(60));
    registrar.Parameter("init_backoff", &TThis::InitBackoff)
        .Default(TExponentialBackoffOptions{
            .InvocationCount = 5,
            .MinBackoff = TDuration::Seconds(1),
            .MaxBackoff = TDuration::Seconds(30),
        });
}

////////////////////////////////////////////////////////////////////////////////

TCompanionResource::TCompanionResource(
    TResourceContextPtr context,
    TDynamicResourceContextPtr dynamicContext)
    : TResourceBase(std::move(context), std::move(dynamicContext))
    , InitRetryCounter_(GetContext()->Profiler.Counter("/companion_resource/init_retry_count"))
{ }

TCompanionResource::~TCompanionResource()
{
    if (DependencyChangedCallback_) {
        for (const auto& dependency : CompanionDependencies_) {
            dependency.Resource->UnsubscribeCompanionStateChanged(DependencyChangedCallback_);
        }
    }
    if (KeepAliveExecutor_) {
        YT_UNUSED_FUTURE(KeepAliveExecutor_->Stop());
    }
    std::vector<ICompanionClientPtr> clients;
    if (CompanionClient_) {
        clients.push_back(CompanionClient_);
    }
    {
        auto guard = Guard(CompanionClientsLock_);
        for (const auto& entry : CompanionClientsByProcessId_) {
            const auto& client = entry.second;
            if (client != CompanionClient_) {
                clients.push_back(client);
            }
        }
    }
    if (clients.empty()) {
        return;
    }
    auto context = GetContext();
    TUnloadResourceCommandArg arg;
    arg.IncarnationId = context->ResourceInstanceId;
    arg.IncarnationGeneration = context->ResourceIncarnationGeneration;
    auto argument = NYson::ConvertToYsonString(arg);
    // Detached best-effort unload captures no |this|. The incarnation fence
    // makes a delayed unload harmless after a successor has initialized.
    for (const auto& client : clients) {
        context->Invoker->Invoke(BIND([
            client,
            resourceId = context->ResourceId,
            argument,
            logger = Logger
        ] {
            const auto& Logger = logger;
            try {
                auto response = NConcurrency::WaitFor(
                    client->ResourceExecute(resourceId, ECompanionResourceCommand::Unload, argument))
                    .ValueOrThrow();
                if (response->Status != ECompanionResourceExecuteStatus::Ok) {
                    YT_TLOG_WARNING("Best-effort companion resource unload failed")
                        .With("ResourceId", resourceId)
                        .With("Status", response->Status)
                        .With(response->Error);
                }
            } catch (const std::exception& ex) {
                YT_TLOG_WARNING("Best-effort companion resource unload failed")
                    .With("ResourceId", resourceId)
                    .With(ex);
            }
        }));
    }
}

TFuture<void> TCompanionResource::Load(const THashMap<TResourceId, IResourcePtr>& dependencies)
{
    return BIND(&TCompanionResource::DoLoad, MakeStrong(this), dependencies)
        .AsyncVia(GetBackgroundInvoker())
        .Run();
}

ICompanionClientPtr TCompanionResource::CreateCompanionClient(
    const THashMap<TResourceId, IResourcePtr>& dependencies) const
{
    auto it = dependencies.find(TResourceId(CompanionManagerAlias));
    if (it == dependencies.end()) {
        THROW_ERROR_EXCEPTION(
            "Companion resource must declare a dependency on a companion manager under alias %Qv",
            CompanionManagerAlias)
            .With("resource_id", GetContext()->ResourceId);
    }
    return it->second->As<TCompanionManager>()->CreateCompanionClient(
        GetContext()->StatusProfiler->WithPrefix("/companion_resource_client"),
        GetContext()->Profiler);
}

TFuture<TResourceRevisionPtr> TCompanionResource::PrepareResourceRevision(
    const TResourceRevisionPtr& targetRevision)
{
    return MakeFuture(targetRevision);
}

const ICompanionClientPtr& TCompanionResource::GetCompanionClient() const
{
    return CompanionClient_;
}

void TCompanionResource::DoLoad(const THashMap<TResourceId, IResourcePtr>& dependencies)
{
    CompanionClient_ = CreateCompanionClient(dependencies);

    for (const auto& [resourceId, description] : GetSpec()->Dependencies) {
        auto alias = description->Alias ? *description->Alias : resourceId;
        auto it = dependencies.find(alias);
        if (it == dependencies.end()) {
            THROW_ERROR_EXCEPTION("Resource dependency is missing during companion resource load")
                .With("resource_id", GetContext()->ResourceId)
                .With("dependency_id", resourceId)
                .With("dependency_alias", alias);
        }
        if (auto companionResource = it->second->TryAs<TCompanionResource>()) {
            CompanionDependencies_.push_back({
                .ResourceId = resourceId,
                .Alias = alias,
                .Resource = std::move(companionResource),
            });
        }
    }
    std::sort(
        CompanionDependencies_.begin(),
        CompanionDependencies_.end(),
        [] (const TCompanionDependency& lhs, const TCompanionDependency& rhs) {
            return lhs.ResourceId < rhs.ResourceId;
        });

    auto dynamicContext = GetDynamicContext();
    auto resourceRevision = NConcurrency::WaitFor(
        PrepareResourceRevision(dynamicContext->TargetRevision).ToImmediatelyCancelable(false))
        .ValueOrThrow();
    TrySetPreparedPublicationState(
        dynamicContext,
        resourceRevision,
        std::nullopt);

    auto backoffStrategy = TBackoffStrategy(GetParameters()->InitBackoff);
    // Rethrows the exception in flight when the backoff is exhausted.
    auto backoffOrRethrow = [&] (const std::exception& ex) {
        if (!backoffStrategy.Next()) {
            throw;
        }
        InitRetryCounter_.Increment();
        auto backoff = backoffStrategy.GetBackoff();
        YT_TLOG_WARNING("Companion resource init failed, retrying")
            .With("ResourceId", GetContext()->ResourceId)
            .With("Attempt", backoffStrategy.GetInvocationIndex())
            .With("SleepDuration", backoff)
            .With(ex);
        NConcurrency::TDelayedExecutor::WaitForDuration(backoff);
    };
    while (true) {
        try {
            PublishWithCurrentDependencies(/*onlyIfChanged*/ false);
            break;
        } catch (const TCompanionResourceCommandException& ex) {
            if (IsPermanentCommandStatus(ex.Status)) {
                throw;
            }
            backoffOrRethrow(ex);
        } catch (const std::exception& ex) {
            backoffOrRethrow(ex);
        }
    }

    YT_TLOG_INFO("Companion resource initialized in companion")
        .With("ResourceId", GetContext()->ResourceId)
        .With("CompanionResourceClass", GetParameters()->CompanionResourceClass);

    SubscribeReconfigured(BIND([weakThis = MakeWeak(this)] (
        const TDynamicResourceContextPtr& dynamicContext) {
        if (auto this_ = weakThis.Lock()) {
            this_->ScheduleReconfiguration(dynamicContext);
        }
    }));

    // Close the gap between the initial context snapshot and the subscription.
    ScheduleReconfiguration(GetDynamicContext());

    if (!CompanionDependencies_.empty()) {
        DependencyChangedCallback_ = BIND(&TCompanionResource::OnDependencyChanged, MakeWeak(this))
            .Via(GetBackgroundInvoker());
        for (const auto& dependency : CompanionDependencies_) {
            dependency.Resource->SubscribeCompanionStateChanged(DependencyChangedCallback_);
        }
        // A dependency may have advanced during the initial init RPC.
        OnDependencyChanged();
    }

    KeepAliveExecutor_ = New<NConcurrency::TPeriodicExecutor>(
        GetBackgroundInvoker(),
        BIND(&TCompanionResource::KeepAlive, MakeWeak(this)),
        GetParameters()->KeepAliveInterval);
    KeepAliveExecutor_->Start();
}

void TCompanionResource::InitInCompanion(
    const ICompanionClientPtr& client,
    std::optional<i64> companionProcessId) const
{
    DoCaptureGraph(GetCompanionResourceGraph(), /*waitForDependencies*/ true)
        .InitInCompanion(client, companionProcessId);
}

TCompanionResource::TGraphSnapshot TCompanionResource::CaptureGraph(
    const std::vector<TCompanionResourcePtr>& roots)
{
    THashSet<TResourceInstanceId> visiting;
    THashSet<TResourceInstanceId> collected;
    std::vector<TCompanionResourcePtr> graph;
    for (const auto& root : roots) {
        root->BuildCompanionResourceGraph(&visiting, &collected, &graph);
    }
    return DoCaptureGraph(graph, /*waitForDependencies*/ true);
}

TCompanionResource::TGraphSnapshot TCompanionResource::DoCaptureGraph(
    const std::vector<TCompanionResourcePtr>& graph,
    bool waitForDependencies,
    const TPublicationState* rootState)
{
    TGraphSnapshot snapshot;
    snapshot.Capture(graph, waitForDependencies, rootState);
    return snapshot;
}

std::optional<TDuration> TCompanionResource::TGraphSnapshot::NextBackoff(const TCompanionResourcePtr& resource)
{
    auto& backoff = Backoffs_.try_emplace(
        resource->GetContext()->ResourceInstanceId,
        resource->GetParameters()->InitBackoff)
        .first->second;
    if (!backoff.Next()) {
        return std::nullopt;
    }
    return backoff.GetBackoff();
}

void TCompanionResource::TGraphSnapshot::Capture(
    const std::vector<TCompanionResourcePtr>& graph,
    bool waitForDependencies,
    const TPublicationState* rootState)
{
    std::vector<std::pair<TCompanionResourcePtr, TPublicationState>> resources;
    resources.reserve(graph.size());
    THashMap<TResourceInstanceId, ui64> generations;
    do {
        resources.clear();
        generations.clear();
        for (const auto& resource : graph) {
            auto state = rootState && resource == graph.back()
                ? *rootState
                : resource->GetAppliedPublicationStateGuarded(Guard(resource->PublicationLock_));
            auto mismatch = std::ranges::find_if(state.Dependencies, [&] (const auto& dependency) {
                return GetOrCrash(generations, dependency.IncarnationId) != dependency.ConfigurationGeneration;
            });
            if (mismatch != state.Dependencies.end()) {
                // A job needs a coherent graph now. Primary publications instead
                // retry with fresh dependencies on the next signal or keep-alive.
                auto delay = waitForDependencies ? NextBackoff(resource) : std::nullopt;
                if (!delay) {
                    const auto& resourceId = resource->GetContext()->ResourceId;
                    auto actualGeneration = GetOrCrash(generations, mismatch->IncarnationId);
                    THROW_ERROR_EXCEPTION(
                        "Companion resource %v has an inconsistent generation for dependency %v: expected %v, actual %v",
                        resourceId,
                        mismatch->ResourceId,
                        mismatch->ConfigurationGeneration,
                        actualGeneration)
                        .With("resource_id", resourceId)
                        .With("dependency_id", mismatch->ResourceId)
                        .With("expected_generation", mismatch->ConfigurationGeneration)
                        .With("actual_generation", actualGeneration);
                }
                NConcurrency::TDelayedExecutor::WaitForDuration(*delay);
                break;
            }
            generations.emplace(resource->GetContext()->ResourceInstanceId, state.ConfigurationGeneration);
            resources.emplace_back(resource, std::move(state));
        }
    } while (resources.size() != graph.size());
    Resources_ = std::move(resources);
}

void TCompanionResource::PublishPreparedState(const TPublicationState& state)
{
    auto snapshot = DoCaptureGraph(GetCompanionResourceGraph(), /*waitForDependencies*/ false, &state);
    std::optional<TBackoffStrategy> backoff;
    IStatusErrorStatePtr errorState;
    while (true) {
        try {
            snapshot.InitInCompanion(CompanionClient_, std::nullopt);
            break;
        } catch (const TCompanionResourceCommandException& ex) {
            // A slow revision switch also needs another INIT to commit. A job
            // replaying the old generation cannot drive that switch itself.
            if (!ShouldRetryPublication(state, ex.Status)) {
                throw;
            }
            if (!backoff) {
                backoff.emplace(GetParameters()->InitBackoff);
                errorState = GetContext()->StatusProfiler->ErrorState("/companion_resource/publish");
            }
            if (!backoff->Next()) {
                throw;
            }
            errorState->SetError(TError(ex));
            InitRetryCounter_.Increment();
            auto delay = backoff->GetBackoff();
            YT_TLOG_WARNING("Retrying companion resource update")
                .With("ResourceId", GetContext()->ResourceId)
                .With("ConfigurationGeneration", state.ConfigurationGeneration)
                .With("SleepDuration", delay)
                .With(ex);
            NConcurrency::TDelayedExecutor::WaitForDuration(delay);
            if (!ShouldRetryPublication(state, ex.Status)) {
                return;
            }
        }
    }
    MarkApplied(state);
}

bool TCompanionResource::ShouldRetryPublication(
    const TPublicationState& state,
    ECompanionResourceExecuteStatus status) const
{
    if (IsPermanentCommandStatus(status)) {
        return false;
    }
    auto guard = Guard(PublicationLock_);
    if (Retired_.load() ||
        state.ConfigurationGeneration != PreparedPublicationState_.ConfigurationGeneration ||
        !AppliedPublicationState_ ||
        state.ConfigurationGeneration <= AppliedPublicationState_->ConfigurationGeneration)
    {
        return false;
    }
    return status == ECompanionResourceExecuteStatus::ResourceNotInitialized ||
        state.Dependencies != AppliedPublicationState_->Dependencies;
}

void TCompanionResource::TGraphSnapshot::InitInCompanion(
    const ICompanionClientPtr& client,
    std::optional<i64> companionProcessId) const
{
    for (const auto& [resource, state] : Resources_) {
        resource->InitSelfInCompanion(client, companionProcessId, state);
    }
}

void TCompanionResource::TGraphSnapshot::InitForJob(
    const ICompanionClientPtr& client,
    std::optional<i64> companionProcessId,
    const IStatusProfilerPtr& statusProfiler)
{
    IStatusErrorStatePtr errorState;
    for (int index = 0; index < std::ssize(Resources_);) {
        const auto& [resource, state] = Resources_[index];
        try {
            resource->InitSelfInCompanion(client, companionProcessId, state);
            ++index;
        } catch (const TCompanionResourceCommandException& ex) {
            if (ex.Status != ECompanionResourceExecuteStatus::ResourceNotInitialized) {
                throw;
            }
            auto delay = NextBackoff(resource);
            if (!delay) {
                throw;
            }
            if (!errorState) {
                errorState = statusProfiler->ErrorState("/companion_resource/init");
            }
            errorState->SetError(TError(ex));
            resource->InitRetryCounter_.Increment();
            NConcurrency::TDelayedExecutor::WaitForDuration(*delay);

            // The primary may have advanced while this channel was unavailable.
            // Replay the whole graph so JobInfo describes precisely what succeeded.
            std::vector<TCompanionResourcePtr> graph;
            graph.reserve(Resources_.size());
            for (const auto& entry : Resources_) {
                graph.push_back(entry.first);
            }
            Capture(graph, /*waitForDependencies*/ true);
            index = 0;
        }
    }
}

void TCompanionResource::InitSelfInCompanion(
    const ICompanionClientPtr& client,
    std::optional<i64> companionProcessId,
    const TPublicationState& state) const
{
    if (Retired_.load()) {
        throw TCompanionResourceCommandException(
            ECompanionResourceExecuteStatus::StaleResourceIncarnation) <<= TError("Companion resource incarnation is retired")
            .With("resource_id", GetContext()->ResourceId)
            .With("resource_instance_id", GetContext()->ResourceInstanceId);
    }
    RegisterCompanionClient(client, companionProcessId);
    auto response = ExecuteCommand(
        client,
        ECompanionResourceCommand::Init,
        BuildInitArgument(state));
    if (response->Status != ECompanionResourceExecuteStatus::Ok) {
        ThrowCommandFailed(ECompanionResourceCommand::Init, response);
    }
}

TCompanionResourceInstanceReference TCompanionResource::GetReference(std::optional<TResourceId> alias) const
{
    auto generation = GetAppliedPublicationStateGuarded(Guard(PublicationLock_)).ConfigurationGeneration;
    return MakeReference(generation, std::move(alias));
}

TCompanionResourceInstanceReference TCompanionResource::MakeReference(
    ui64 configurationGeneration,
    std::optional<TResourceId> alias) const
{
    TCompanionResourceInstanceReference reference;
    reference.ResourceId = GetContext()->ResourceId;
    reference.IncarnationId = GetContext()->ResourceInstanceId;
    reference.ConfigurationGeneration = configurationGeneration;
    reference.Alias = std::move(alias);
    return reference;
}

std::vector<TCompanionResourcePtr> TCompanionResource::GetCompanionResourceGraph() const
{
    THashSet<TResourceInstanceId> visiting;
    THashSet<TResourceInstanceId> collected;
    std::vector<TCompanionResourcePtr> result;
    BuildCompanionResourceGraph(&visiting, &collected, &result);
    return result;
}

void TCompanionResource::BuildCompanionResourceGraph(
    THashSet<TResourceInstanceId>* visiting,
    THashSet<TResourceInstanceId>* collected,
    std::vector<TCompanionResourcePtr>* result) const
{
    const auto& instanceId = GetContext()->ResourceInstanceId;
    if (collected->contains(instanceId)) {
        return;
    }
    if (!visiting->insert(instanceId).second) {
        THROW_ERROR_EXCEPTION("Cycle in companion resource dependency graph")
            .With("resource_id", GetContext()->ResourceId)
            .With("resource_instance_id", instanceId);
    }
    for (const auto& dependency : CompanionDependencies_) {
        dependency.Resource->BuildCompanionResourceGraph(visiting, collected, result);
    }
    visiting->erase(instanceId);
    collected->insert(instanceId);
    result->push_back(MakeStrong(const_cast<TCompanionResource*>(this)));
}

std::vector<TCompanionResourceInstanceReference> TCompanionResource::GetCompanionResourceReferences(
    std::optional<TResourceId> alias) const
{
    THashMap<TResourceInstanceId, TResourceId> aliases;
    if (alias) {
        aliases.emplace(GetContext()->ResourceInstanceId, *alias);
    }
    return DoCaptureGraph(GetCompanionResourceGraph(), /*waitForDependencies*/ false)
        .GetReferences(aliases);
}

std::vector<TCompanionResourceInstanceReference> TCompanionResource::TGraphSnapshot::GetReferences(
    const THashMap<TResourceInstanceId, TResourceId>& aliases) const
{
    std::vector<TCompanionResourceInstanceReference> references;
    references.reserve(Resources_.size());
    for (const auto& [resource, state] : Resources_) {
        auto it = aliases.find(resource->GetContext()->ResourceInstanceId);
        references.push_back(resource->MakeReference(
            state.ConfigurationGeneration,
            it != aliases.end() ? std::make_optional(it->second) : std::nullopt));
    }
    return references;
}

std::vector<TCompanionResourceInstanceReference> TCompanionResource::GetDependencyReferences() const
{
    // Read under the parent's publication lock so a concurrent preparation cannot
    // overwrite a newer dependency snapshot. Locks are taken only down the DAG.
    std::vector<TCompanionResourceInstanceReference> references;
    references.reserve(CompanionDependencies_.size());
    for (const auto& dependency : CompanionDependencies_) {
        references.push_back(dependency.Resource->GetReference(dependency.Alias));
    }
    return references;
}

void TCompanionResource::PublishWithCurrentDependencies(bool onlyIfChanged)
{
    TPublicationState state;
    {
        auto guard = Guard(PublicationLock_);
        auto dependencies = GetDependencyReferences();
        if (PreparedPublicationState_.Dependencies != dependencies) {
            PreparedPublicationState_.Dependencies = std::move(dependencies);
            ++PreparedPublicationState_.ConfigurationGeneration;
        } else if (onlyIfChanged) {
            return;
        }
        state = PreparedPublicationState_;
    }
    PublishPreparedState(state);
}

void TCompanionResource::OnDependencyChanged()
{
    if (Retired_.load()) {
        return;
    }
    try {
        PublishWithCurrentDependencies(/*onlyIfChanged*/ true);
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Failed to publish companion resource dependency change")
            .With("ResourceId", GetContext()->ResourceId)
            .With(ex);
    }
}

const TCompanionResource::TPublicationState& TCompanionResource::GetAppliedPublicationStateGuarded(
    const TGuard<TSpinLock>& /*guard*/) const
{
    YT_ASSERT_SPINLOCK_AFFINITY(PublicationLock_);
    THROW_ERROR_EXCEPTION_UNLESS(
        AppliedPublicationState_,
        "Companion resource has no applied publication state")
        .With("resource_id", GetContext()->ResourceId);
    return *AppliedPublicationState_;
}

NYson::TYsonString TCompanionResource::BuildInitArgument(
    const TPublicationState& state) const
{
    TInitResourceCommandArg arg;
    arg.Spec = GetSpec();
    arg.DynamicSpec = state.DynamicContext->DynamicResourceSpec;
    arg.IncarnationId = GetContext()->ResourceInstanceId;
    arg.IncarnationGeneration = GetContext()->ResourceIncarnationGeneration;
    arg.ConfigurationGeneration = state.ConfigurationGeneration;
    arg.ResourceRevision = state.ResourceRevision;
    arg.Dependencies = state.Dependencies;
    return NYson::ConvertToYsonString(arg);
}

TCompanionResourceExecuteResponsePtr TCompanionResource::ExecuteCommand(
    const ICompanionClientPtr& client,
    ECompanionResourceCommand command,
    const NYson::TYsonString& argument) const
{
    return NConcurrency::WaitFor(
        client->ResourceExecute(GetContext()->ResourceId, command, argument))
        .ValueOrThrow();
}

void TCompanionResource::ThrowCommandFailed(
    ECompanionResourceCommand command,
    const TCompanionResourceExecuteResponsePtr& response) const
{
    auto message = response->Status == ECompanionResourceExecuteStatus::ResourceNotFound
        ? "Companion has no factory for the companion resource class"
        : "Companion resource command failed";
    throw TCompanionResourceCommandException(response->Status) <<= TError("%v", message)
        .With("resource_id", GetContext()->ResourceId)
        .With("companion_resource_class", GetParameters()->CompanionResourceClass)
        .With("command", command)
        .With("status", response->Status)
        .With(response->Error);
}

TResourceRevisionState TCompanionResource::GetRevisionState() const
{
    auto dynamicContext = GetDynamicContext();
    auto guard = Guard(PublicationLock_);
    return {
        .AppliedRevisionId = AppliedPublicationState_ && AppliedPublicationState_->ResourceRevision
            ? std::make_optional(AppliedPublicationState_->ResourceRevision->RevisionId)
            : std::nullopt,
        .TargetRevisionId = dynamicContext->TargetRevision
            ? std::make_optional(dynamicContext->TargetRevision->RevisionId)
            : std::nullopt,
    };
}

std::optional<TCompanionResource::TPublicationState> TCompanionResource::TrySetPreparedPublicationState(
    const TDynamicResourceContextPtr& dynamicContext,
    const TResourceRevisionPtr& resourceRevision,
    std::optional<ui64> preparationEpoch)
{
    if (dynamicContext->TargetRevision) {
        THROW_ERROR_EXCEPTION_UNLESS(resourceRevision,
            "Resource revision preparation returned no revision for a non-empty target")
            .With("resource_id", GetContext()->ResourceId)
            .With("target_revision_id", dynamicContext->TargetRevision->RevisionId);
        THROW_ERROR_EXCEPTION_UNLESS(
            resourceRevision->RevisionId == dynamicContext->TargetRevision->RevisionId,
            "Prepared resource revision id differs from the target revision id")
            .With("resource_id", GetContext()->ResourceId)
            .With("target_revision_id", dynamicContext->TargetRevision->RevisionId)
            .With("prepared_revision_id", resourceRevision->RevisionId);
    } else {
        THROW_ERROR_EXCEPTION_UNLESS(!resourceRevision,
            "Resource revision preparation returned a revision for an empty target")
            .With("resource_id", GetContext()->ResourceId)
            .With("prepared_revision_id", resourceRevision->RevisionId);
    }

    auto guard = Guard(PublicationLock_);
    if (preparationEpoch && *preparationEpoch != PreparationEpoch_) {
        return std::nullopt;
    }
    PreparedPublicationState_.DynamicContext = dynamicContext;
    PreparedPublicationState_.ResourceRevision = resourceRevision;
    PreparedPublicationState_.Dependencies = GetDependencyReferences();
    if (preparationEpoch) {
        ++PreparedPublicationState_.ConfigurationGeneration;
    }
    return PreparedPublicationState_;
}

void TCompanionResource::PrepareAndPublish(
    ui64 preparationEpoch,
    const TDynamicResourceContextPtr& dynamicContext)
{
    auto resourceRevision = NConcurrency::WaitFor(
        PrepareResourceRevision(dynamicContext->TargetRevision).ToImmediatelyCancelable(false))
        .ValueOrThrow();
    auto publicationState = TrySetPreparedPublicationState(
        dynamicContext,
        resourceRevision,
        preparationEpoch);
    if (!publicationState) {
        YT_TLOG_DEBUG("Ignoring obsolete prepared companion resource revision")
            .With("ResourceId", GetContext()->ResourceId)
            .With("PreparationEpoch", preparationEpoch);
        return;
    }

    PublishPreparedState(*publicationState);
}

void TCompanionResource::MarkApplied(const TPublicationState& state)
{
    bool changed = false;
    {
        auto guard = Guard(PublicationLock_);
        if (!AppliedPublicationState_ ||
            state.ConfigurationGeneration > AppliedPublicationState_->ConfigurationGeneration)
        {
            AppliedPublicationState_ = state;
            changed = true;
        }
    }
    if (changed) {
        CompanionStateChanged_.Fire();
    }
}

void TCompanionResource::OnReconfigured(
    ui64 preparationEpoch,
    const TDynamicResourceContextPtr& dynamicContext)
{
    try {
        PrepareAndPublish(preparationEpoch, dynamicContext);
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Failed to prepare or publish companion resource revision")
            .With("ResourceId", GetContext()->ResourceId)
            .With(ex);
    }
    FinishPreparation(preparationEpoch);
}

void TCompanionResource::ScheduleReconfiguration(
    const TDynamicResourceContextPtr& dynamicContext)
{
    ui64 preparationEpoch;
    {
        auto guard = Guard(PublicationLock_);
        if (PreparedPublicationState_.DynamicContext == dynamicContext ||
            PreparingDynamicContext_ == dynamicContext)
        {
            return;
        }
        PreparingDynamicContext_ = dynamicContext;
        preparationEpoch = ++PreparationEpoch_;
    }
    GetBackgroundInvoker()->Invoke(BIND(
        &TCompanionResource::OnReconfigured,
        MakeWeak(this),
        preparationEpoch,
        dynamicContext));
}

void TCompanionResource::FinishPreparation(ui64 preparationEpoch)
{
    auto guard = Guard(PublicationLock_);
    if (preparationEpoch == PreparationEpoch_) {
        PreparingDynamicContext_.Reset();
    }
}

void TCompanionResource::RegisterCompanionClient(
    const ICompanionClientPtr& client,
    std::optional<i64> companionProcessId) const
{
    if (!companionProcessId) {
        return;
    }
    auto guard = Guard(CompanionClientsLock_);
    CompanionClientsByProcessId_[*companionProcessId] = client;
}

void TCompanionResource::KeepAlive()
{
    if (Retired_.load()) {
        return;
    }
    // The periodic executor kickstarts immediately after Start; the resource was
    // initialized just before that, so the first tick carries no information.
    if (!std::exchange(FirstKeepAliveTickSkipped_, true)) {
        return;
    }
    try {
        auto dynamicContext = GetDynamicContext();
        bool needsPreparation;
        bool pendingDependencies;
        {
            auto guard = Guard(PublicationLock_);
            needsPreparation = PreparedPublicationState_.DynamicContext != dynamicContext;
            pendingDependencies = PreparedPublicationState_.Dependencies != AppliedPublicationState_->Dependencies;
        }
        if (needsPreparation) {
            ScheduleReconfiguration(dynamicContext);
            // A slow or failed preparation must not block retrying a dependency change.
            if (!pendingDependencies) {
                return;
            }
        }
        // Idempotent: no-ops when the specs are already applied, retries a
        // previously failed reconfigure and heals the resource channel process
        // after a restart even when no batches flow.
        PublishWithCurrentDependencies(/*onlyIfChanged*/ false);
    } catch (const TCompanionResourceCommandException& ex) {
        if (ex.Status == ECompanionResourceExecuteStatus::StaleResourceIncarnation) {
            Retired_.store(true);
            YT_UNUSED_FUTURE(KeepAliveExecutor_->Stop());
            YT_TLOG_INFO("Stopping keep-alive for stale companion resource incarnation")
                .With("ResourceId", GetContext()->ResourceId)
                .With(ex);
            return;
        }
        YT_TLOG_WARNING("Companion resource keep-alive failed")
            .With("ResourceId", GetContext()->ResourceId)
            .With(ex);
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Companion resource keep-alive failed")
            .With("ResourceId", GetContext()->ResourceId)
            .With(ex);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanion
