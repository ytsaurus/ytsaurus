#include "test_state_environment.h"

#include <yt/yt/flow/library/cpp/process_function/host/runtime_init_context.h>

#include <yt/yt/flow/library/cpp/tables/unittests/mock/key_states.h>
#include <yt/yt/flow/library/cpp/tables/unittests/mock/partition_states.h>

#include <yt/yt/flow/library/cpp/common/input_context.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/state.h>

#include <yt/yt/flow/library/cpp/misc/retryable_client.h>
#include <yt/yt/flow/library/cpp/misc/retryable_transaction.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/client/cache/cache.h>
#include <yt/yt/client/unittests/mock/client.h>

#include <yt/yt/core/misc/guid.h>

namespace NYT::NFlow::NTesting {

////////////////////////////////////////////////////////////////////////////////

namespace {

//! Init context that delegates internal-state operations to a real TRuntimeInitContext but
//! resolves external state managers and joiners from in-memory maps shared with
//! TTestStateEnvironment.
class TExternalAwareInitContext
    : public IRuntimeInitContext
{
public:
    using TExternalManagerMap = THashMap<TStateName, IExternalStateManagerPtr>;
    using TExternalJoinerMap = THashMap<TStateName, IExternalStateJoinerPtr>;
    using TStaticResourceMap = THashMap<TResourceId, IResourcePtr>;

    TExternalAwareInitContext(
        IRuntimeInitContextPtr underlying,
        std::shared_ptr<TExternalManagerMap> externalManagers,
        std::shared_ptr<TExternalJoinerMap> externalJoiners,
        std::shared_ptr<TStaticResourceMap> staticResources,
        std::shared_ptr<THashSet<std::string>> asyncProcessorNames,
        std::shared_ptr<IRuntimeContextPtr> resultHandlerContext)
        : Underlying_(std::move(underlying))
        , ExternalManagers_(std::move(externalManagers))
        , ExternalJoiners_(std::move(externalJoiners))
        , StaticResources_(std::move(staticResources))
        , AsyncProcessorNames_(std::move(asyncProcessorNames))
        , ResultHandlerContext_(std::move(resultHandlerContext))
    { }

    TFuture<IMutableStateKeyProviderPtr> CreateMutableStateKeyProvider(std::function<IStateHolderPtr()> ctor) const override
    {
        return Underlying_->CreateMutableStateKeyProvider(std::move(ctor));
    }

    TFuture<IMutableStateKeyProviderPtr> CreateMutableStateKeyProviderWithOptions(
        std::function<IStateHolderPtr()> ctor,
        TMutableStateKeyClientOptions options) const override
    {
        return Underlying_->CreateMutableStateKeyProviderWithOptions(std::move(ctor), options);
    }

    TFuture<IJoinedStateKeyProviderPtr> CreateJoinedStateKeyProvider(std::function<IStateHolderPtr()> ctor) const override
    {
        return Underlying_->CreateJoinedStateKeyProvider(std::move(ctor));
    }

    IInitContextPtr AsPartition() const override
    {
        return Underlying_->AsPartition();
    }

    IInitContextPtr AsKey(TKey key) const override
    {
        return Underlying_->AsKey(std::move(key));
    }

    IRuntimeInitContextPtr WithPrefix(TStringBuf prefix) const override
    {
        return New<TExternalAwareInitContext>(
            Underlying_->WithPrefix(prefix),
            ExternalManagers_,
            ExternalJoiners_,
            StaticResources_,
            AsyncProcessorNames_,
            ResultHandlerContext_);
    }

    const TStateName& GetPrefix() const override
    {
        return Underlying_->GetPrefix();
    }

    NYTree::IMapNodePtr GetParametersNode() const override
    {
        return Underlying_->GetParametersNode();
    }

    NYTree::TYsonStructPtr GetParametersObject() const override
    {
        return Underlying_->GetParametersObject();
    }

    IResourcePtr GetStaticResource(const TResourceId& resourceId) const override
    {
        auto iter = StaticResources_->find(resourceId);
        if (iter == StaticResources_->end()) {
            THROW_ERROR_EXCEPTION("Static resource %Qv is not registered in the test environment", resourceId);
        }
        return iter->second;
    }

    NProfiling::TProfiler GetProfiler() const override
    {
        return Underlying_->GetProfiler();
    }

    IComputationTracerPtr GetComputationTracer() const override
    {
        return Underlying_->GetComputationTracer();
    }

    NHttp::IClientPtr GetHttpClient() const override
    {
        return Underlying_->GetHttpClient();
    }

    NHttp::IClientPtr GetHttpsClient() const override
    {
        return Underlying_->GetHttpsClient();
    }

    TPartitionId GetPartitionId() const override
    {
        return Underlying_->GetPartitionId();
    }

    TComputationId GetComputationId() const override
    {
        return Underlying_->GetComputationId();
    }

protected:
    // The harness takes the processor from each task and runs it itself; only the checks of the worker remain.
    void RegisterAsyncProcessor(TAsyncProcessorDescriptorPtr descriptor) const override
    {
        const auto& name = descriptor->Name;
        THROW_ERROR_EXCEPTION_IF(name.empty(), "Async processor has an empty name");
        THROW_ERROR_EXCEPTION_UNLESS(AsyncProcessorNames_->insert(name).second, "Async processor %Qv is registered twice", name);
    }

    IRuntimeContextPtr GetResultHandlerContext() const override
    {
        // #TProcessFunctionTestHarness sets the context before it runs the handlers.
        YT_VERIFY(*ResultHandlerContext_);
        return *ResultHandlerContext_;
    }

    IExternalStateManagerPtr GetExternalStateManagerOrThrow(const TStateName& name) const override
    {
        auto it = ExternalManagers_->find(name);
        if (it == ExternalManagers_->end()) {
            THROW_ERROR_EXCEPTION("External state manager %Qv is not registered in the test environment", name);
        }
        return it->second;
    }

    IExternalStateJoinerPtr GetExternalStateJoinerOrThrow(const TStateName& name) const override
    {
        auto it = ExternalJoiners_->find(name);
        if (it == ExternalJoiners_->end()) {
            THROW_ERROR_EXCEPTION("External state joiner %Qv is not registered in the test environment", name);
        }
        return it->second;
    }

private:
    const IRuntimeInitContextPtr Underlying_;
    const std::shared_ptr<TExternalManagerMap> ExternalManagers_;
    const std::shared_ptr<TExternalJoinerMap> ExternalJoiners_;
    const std::shared_ptr<TStaticResourceMap> StaticResources_;
    const std::shared_ptr<THashSet<std::string>> AsyncProcessorNames_;
    const std::shared_ptr<IRuntimeContextPtr> ResultHandlerContext_;
};

class TTestClientsCache
    : public NClient::NCache::IClientsCache
{
public:
    explicit TTestClientsCache(NApi::IClientPtr client)
        : Client_(std::move(client))
    { }

    NApi::IClientPtr GetClient(TStringBuf /*cluster*/) override
    {
        return Client_;
    }

private:
    const NApi::IClientPtr Client_;
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

TTestStateEnvironment::TTestStateEnvironment(NTableClient::TTableSchemaPtr keySchema)
{
    ManagerContext_ = New<TJobStateManagerContext>();
    ManagerContext_->ComputationId = TComputationId("test-computation");
    ManagerContext_->PartitionId = TPartitionId(TGuid::Create());
    ManagerContext_->Logger = NLogging::TLogger("ProcessFunctionTest");
    ManagerContext_->Profiler = NProfiling::TProfiler();
    ManagerContext_->KeyStates = New<NTables::TInMemoryKeyStates>();
    ManagerContext_->PartitionStates = New<NTables::TInMemoryPartitionStates>();
    ManagerContext_->KeySchema = std::move(keySchema);
    // StateCache is null — cache disabled.

    auto dynamicContext = New<TDynamicJobStateManagerContext>();
    dynamicContext->StateManager = New<TDynamicStateManagerSpec>();

    StateManager_ = New<TJobStateManager>(ManagerContext_, std::move(dynamicContext));
    ExternalManagers_ = std::make_shared<TExternalManagerMap>();
    ExternalJoiners_ = std::make_shared<TExternalJoinerMap>();
    StaticResources_ = std::make_shared<TStaticResourceMap>();
    AsyncProcessorNames_ = std::make_shared<THashSet<std::string>>();
    ResultHandlerContext_ = std::make_shared<IRuntimeContextPtr>();
    Logger_ = ManagerContext_->Logger;
    StatusProfiler_ = CreateSyncStatusProfiler(Logger_);
    ClientsCache_ = New<TTestClientsCache>(New<NApi::TMockClient>());
    Invoker_ = GetSyncInvoker();
    PrimaryRetryableClient_ = CreateRetryableClient(
        ClientsCache_->GetClient("primary"),
        Invoker_,
        StatusProfiler_->WithPrefix("/retryable_client"),
        Logger_)
        ->WithErrorComponent("/process_function/default");
    RebuildInitContext();
}

void TTestStateEnvironment::SetStaticParameters(const NYTree::TYsonStructPtr& parameters)
{
    EnsureProcessFunctionContextMutable();
    StaticParametersNode_ = NYTree::ConvertTo<NYTree::IMapNodePtr>(parameters);
    StaticParametersObject_ = parameters;
    RebuildInitContext();
}

void TTestStateEnvironment::SetProfiler(NProfiling::TProfiler profiler)
{
    EnsureProcessFunctionContextMutable();
    Profiler_ = std::move(profiler);
    RebuildInitContext();
}

void TTestStateEnvironment::SetHttpClient(NHttp::IClientPtr client)
{
    EnsureProcessFunctionContextMutable();
    HttpClient_ = std::move(client);
    RebuildInitContext();
}

void TTestStateEnvironment::SetHttpsClient(NHttp::IClientPtr client)
{
    EnsureProcessFunctionContextMutable();
    HttpsClient_ = std::move(client);
    RebuildInitContext();
}

void TTestStateEnvironment::SetLogger(NLogging::TLogger logger)
{
    EnsureProcessFunctionContextMutable();
    Logger_ = std::move(logger);
}

void TTestStateEnvironment::SetStatusProfiler(IStatusProfilerPtr statusProfiler)
{
    EnsureProcessFunctionContextMutable();
    StatusProfiler_ = std::move(statusProfiler);
}

void TTestStateEnvironment::SetClientsCache(NClient::NCache::IClientsCachePtr clientsCache)
{
    EnsureProcessFunctionContextMutable();
    ClientsCache_ = std::move(clientsCache);
}

void TTestStateEnvironment::SetInvoker(IInvokerPtr invoker)
{
    EnsureProcessFunctionContextMutable();
    Invoker_ = std::move(invoker);
}

void TTestStateEnvironment::SetPrimaryRetryableClient(IRetryableClientPtr client)
{
    EnsureProcessFunctionContextMutable();
    PrimaryRetryableClient_ = std::move(client);
}

TProcessFunctionContextPtr TTestStateEnvironment::CreateProcessFunctionContext()
{
    ProcessFunctionContextFrozen_ = true;

    auto context = New<TProcessFunctionContext>();
    context->InitContext = InitContext_;
    context->ClientsCache = ClientsCache_;
    context->Invoker = Invoker_;
    context->RetryableClient = PrimaryRetryableClient_;
    context->Logger = Logger_;
    context->StatusProfiler = StatusProfiler_;
    return context;
}

void TTestStateEnvironment::InitProcessFunction(const IProcessFunctionBasePtr& function)
{
    AsyncProcessorNames_->clear();
    function->Init(InitContext_);
}

void TTestStateEnvironment::InitProcessFunction(
    const IProcessFunctionBasePtr& function,
    const TProcessFunctionContextPtr& context)
{
    AsyncProcessorNames_->clear();
    function->Init(context->InitContext);
}

void TTestStateEnvironment::EnsureProcessFunctionContextMutable() const
{
    THROW_ERROR_EXCEPTION_IF(
        ProcessFunctionContextFrozen_,
        "Process-function context dependencies must be configured before Create<T>()");
}

void TTestStateEnvironment::RebuildInitContext()
{
    InitContext_ = New<TExternalAwareInitContext>(
        New<TRuntimeInitContext>(
            StateManager_->CreateContext(),
            StateManager_,
            ManagerContext_->ComputationId,
            ManagerContext_->PartitionId,
            StaticParametersNode_,
            StaticParametersObject_,
            /*staticResources*/ THashMap<TResourceId, IResourcePtr>{},
            Profiler_,
            HttpClient_,
            HttpsClient_),
        ExternalManagers_,
        ExternalJoiners_,
        StaticResources_,
        AsyncProcessorNames_,
        ResultHandlerContext_);
}

IRuntimeInitContextPtr TTestStateEnvironment::MakeReloadedInitContext()
{
    Sync();

    auto dynamicContext = New<TDynamicJobStateManagerContext>();
    dynamicContext->StateManager = New<TDynamicStateManagerSpec>();
    auto manager = New<TJobStateManager>(ManagerContext_, std::move(dynamicContext));
    return New<TRuntimeInitContext>(
        manager->CreateContext(),
        manager,
        ManagerContext_->ComputationId,
        ManagerContext_->PartitionId);
}

const IRuntimeInitContextPtr& TTestStateEnvironment::GetInitContext() const
{
    return InitContext_;
}

const TJobStateManagerPtr& TTestStateEnvironment::GetStateManager() const
{
    return StateManager_;
}

TPartitionId TTestStateEnvironment::GetPartitionId() const
{
    return ManagerContext_->PartitionId;
}

TComputationId TTestStateEnvironment::GetComputationId() const
{
    return ManagerContext_->ComputationId;
}

void TTestStateEnvironment::SetResultHandlerContext(IRuntimeContextPtr context)
{
    *ResultHandlerContext_ = std::move(context);
}

void TTestStateEnvironment::Sync()
{
    StateManager_->Sync(/*transaction*/ nullptr);

    for (const auto& [name, joiner] : *ExternalJoiners_) {
        joiner->Reset();
    }
}

void TTestStateEnvironment::PreloadKeyStates(const IInputContextPtr& inputContext)
{
    NConcurrency::WaitFor(StateManager_->PreloadKeyStates(inputContext))
        .ThrowOnError();
}

void TTestStateEnvironment::PreloadEpoch(const IInputContextPtr& input)
{
    PreloadKeyStates(input);

    auto keys = ExtractKeys(input);
    for (const auto& [name, manager] : *ExternalManagers_) {
        NConcurrency::WaitFor(manager->PreloadKeyStates(keys)).ThrowOnError();
    }
}

void TTestStateEnvironment::CommitEpoch(const std::function<void(const IRetryableTransactionPtr&)>& enrollSync)
{
    auto sync = [&] (const IRetryableTransactionPtr& transaction) {
        if (enrollSync) {
            enrollSync(transaction);
        }

        Sync();
    };

    if (EpochCommits_.empty()) {
        // No external store; still exercise the sync enrollment.
        sync(enrollSync ? CreateRetryableTransaction() : nullptr);
        return;
    }

    // Each store commits on its own client, so enroll the sync writes into the first store only —
    // enrolling into every store would double-commit them.
    bool epochSynced = false;
    for (const auto& commit : EpochCommits_) {
        auto transaction = CreateRetryableTransaction();
        if (!epochSynced) {
            sync(transaction);
            epochSynced = true;
        }

        commit(transaction);
    }
}

void TTestStateEnvironment::RegisterEpochCommit(std::function<void(const IRetryableTransactionPtr&)> commit)
{
    EpochCommits_.push_back(std::move(commit));
}

void TTestStateEnvironment::RegisterStaticResource(const TResourceId& resourceId, IResourcePtr resource)
{
    EmplaceOrCrash(*StaticResources_, resourceId, std::move(resource));
}

void TTestStateEnvironment::RegisterExternalState(const TStateName& name, IExternalStateManagerPtr manager)
{
    // The init context resolves managers by GetPrefix(), which equals the prefix the
    // function reaches via WithPrefix(name) from the root (empty) prefix.
    auto prefix = CanonicalizeStateName(name);
    EmplaceOrCrash(*ExternalManagers_, prefix, std::move(manager));
}

TInMemorySimpleExternalStateManagerPtr TTestStateEnvironment::RegisterExternalState(
    const TStateName& name,
    NTableClient::TTableSchemaPtr stateSchema,
    NTableClient::TTableSchemaPtr keySchema)
{
    return RegisterExternalState(name, std::move(stateSchema), std::move(keySchema), nullptr);
}

TInMemorySimpleExternalStateManagerPtr TTestStateEnvironment::RegisterExternalState(
    const TStateName& name,
    NTableClient::TTableSchemaPtr stateSchema,
    NTableClient::TTableSchemaPtr keySchema,
    TExternalStateTimestampSpecPtr timestampSpec)
{
    auto manager = New<TInMemorySimpleExternalStateManager>(std::move(stateSchema), std::move(keySchema), std::move(timestampSpec));
    RegisterExternalState(name, manager);
    // Ends the manager's epoch with the harness epoch, as the worker's Sync would.
    RegisterEpochCommit([manager] (const IRetryableTransactionPtr& transaction) {
        manager->Sync(transaction);
    });
    return manager;
}

void TTestStateEnvironment::RegisterExternalStateJoiner(const TStateName& name, IExternalStateJoinerPtr joiner)
{
    auto prefix = CanonicalizeStateName(name);
    EmplaceOrCrash(*ExternalJoiners_, prefix, std::move(joiner));
}

TInMemorySimpleExternalStateJoinerPtr TTestStateEnvironment::RegisterExternalStateJoiner(
    const TStateName& name,
    NTableClient::TTableSchemaPtr stateSchema,
    NTableClient::TTableSchemaPtr keySchema)
{
    return RegisterExternalStateJoiner(name, std::move(stateSchema), std::move(keySchema), nullptr);
}

TInMemorySimpleExternalStateJoinerPtr TTestStateEnvironment::RegisterExternalStateJoiner(
    const TStateName& name,
    NTableClient::TTableSchemaPtr stateSchema,
    NTableClient::TTableSchemaPtr keySchema,
    TExternalStateTimestampSpecPtr timestampSpec)
{
    auto joiner = New<TInMemorySimpleExternalStateJoiner>(std::move(stateSchema), std::move(keySchema), std::move(timestampSpec));
    RegisterExternalStateJoiner(name, joiner);
    return joiner;
}

TStateJoinerSpecPtr TTestStateEnvironment::RegisterStateJoiner(
    const TStateName& name,
    const TStateName& stateName,
    NTableClient::TTableSchemaPtr keySchemaOverride)
{
    auto spec = New<TStateJoinerSpec>();
    // Read this environment's own computation's state, so the producing function (run against
    // the same environment) writes exactly what the joiner reads back.
    spec->ComputationId = ManagerContext_->ComputationId;
    spec->StateName = stateName;
    spec->JoinOn = New<TStateJoinSpec>();
    spec->JoinOn->KeySchemaOverride = std::move(keySchemaOverride);
    spec->AutoPreload = false;
    EmplaceOrCrash(ManagerContext_->StateJoiners, CanonicalizeStateName(name), spec);
    return spec;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTesting
