#pragma once

#include "entity_builders.h"
#include "in_memory_external_state_manager.h"

#include <yt/yt/flow/library/cpp/common/process_function.h>
#include <yt/yt/flow/library/cpp/common/runtime_init_context.h>

#include <yt/yt/flow/library/cpp/computation/job_state/state_manager.h>

#include <yt/yt/flow/library/cpp/common/external_state_manager.h>
#include <yt/yt/flow/library/cpp/common/state_client.h>

#include <yt/yt/flow/library/cpp/misc/public.h>
#include <yt/yt/flow/library/cpp/status_profiler/public.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>

#include <concepts>
#include <functional>
#include <memory>
#include <vector>

namespace NYT::NFlow::NTesting {

////////////////////////////////////////////////////////////////////////////////

//! Test fixture exposing an IRuntimeInitContext over fresh in-memory state tables, for
//! driving IProcessFunction::Init and reading back the state a function writes.
class TTestStateEnvironment
{
public:
    explicit TTestStateEnvironment(NTableClient::TTableSchemaPtr keySchema = DefaultTestKeySchema());

    const IRuntimeInitContextPtr& GetInitContext() const;
    const TJobStateManagerPtr& GetStateManager() const;

    //! Snapshots and freezes the configured constructor dependencies. Repeated snapshots are allowed.
    TProcessFunctionContextPtr CreateProcessFunctionContext();

    template <class TFunction>
    IProcessFunctionBasePtr CreateProcessFunction()
    {
        return CreateProcessFunction<TFunction>(CreateProcessFunctionContext());
    }

    template <class TFunction>
    IProcessFunctionBasePtr CreateProcessFunction(
        const TProcessFunctionContextPtr& context)
    {
        return ConstructProcessFunction<TFunction>(context);
    }

    //! Initializes |function| as a new job does: the names of its async processors must be unique.
    void InitProcessFunction(const IProcessFunctionBasePtr& function);
    void InitProcessFunction(
        const IProcessFunctionBasePtr& function,
        const TProcessFunctionContextPtr& context);

    //! The partition id the init context reports, freshly generated per environment.
    TPartitionId GetPartitionId() const;

    //! The computation id the init context reports.
    TComputationId GetComputationId() const;

    //! Sets the static ``function_parameters`` the init context hands out: |parameters| is
    //! served by GetParameters<T>() as is (production parses the block into the registered type
    //! instead) and serialized to the raw node. Call before Create<T>().
    void SetStaticParameters(const NYTree::TYsonStructPtr& parameters);

    //! Sets the profiler the init context hands to IRuntimeInitContext::GetProfiler(); rebuilds
    //! the init context. Call before Create<T>(). Defaults to a null profiler.
    void SetProfiler(NProfiling::TProfiler profiler);

    //! Sets the HTTP clients exposed by the init context. Call before Create<T>().
    void SetHttpClient(NHttp::IClientPtr client);
    void SetHttpsClient(NHttp::IClientPtr client);

    //! Configures constructor-only dependencies. Call before Create<T>().
    void SetLogger(NLogging::TLogger logger);
    void SetStatusProfiler(IStatusProfilerPtr statusProfiler);
    void SetClientsCache(NClient::NCache::IClientsCachePtr clientsCache);
    void SetInvoker(IInvokerPtr invoker);
    void SetPrimaryRetryableClient(IRetryableClientPtr client);

    //! Sets the runtime context that the result handlers of async processors get;
    //! #TProcessFunctionTestHarness runs their tasks.
    void SetResultHandlerContext(IRuntimeContextPtr context);

    //! Persists pending state into the in-memory tables.
    void Sync();

    //! Preloads key states for the given input context, mirroring what the worker does
    //! before each Process. Must be called after the function's Init (which registers
    //! the state providers) and before reading state via GetState.
    void PreloadKeyStates(const IInputContextPtr& inputContext);

    //! Preloads internal and every registered external state for |input|'s keys.
    void PreloadEpoch(const IInputContextPtr& input);

    //! Commits internal state and every registered external store, ending an epoch. |enrollSync|,
    //! if given, runs once before state is synchronized and joiners are reset, using the first
    //! store's transaction or a test transaction when there are no stores.
    void CommitEpoch(const std::function<void(const IRetryableTransactionPtr&)>& enrollSync = {});

    //! Registers a commit run by CommitEpoch. The callback receives the epoch's transaction and
    //! commits it against the fixture's own client.
    void RegisterEpochCommit(std::function<void(const IRetryableTransactionPtr&)> commit);

    //! Registers a static resource under |resourceId|, making it visible to the function via
    //! IRuntimeInitContext::GetStaticResource — the test analogue of listing the resource in
    //! the computation's ``required_resource_ids``. Call before Init.
    void RegisterStaticResource(const TResourceId& resourceId, IResourcePtr resource);

    //! Registers an arbitrary external state manager under |name| (the same name the function
    //! passes to InitExternalStateClient). Lets a test plug in any IExternalStateManager — the
    //! in-memory simple one, or a real manager (e.g. a serializable-profile TProfileManager)
    //! constructed over a mock YT client.
    void RegisterExternalState(const TStateName& name, IExternalStateManagerPtr manager);

    //! Convenience over RegisterExternalState: builds an in-memory simple manager, synced at
    //! every CommitEpoch, and returns it so the test can read the resulting state back via
    //! GetState(key) after the function ran.
    TInMemorySimpleExternalStateManagerPtr RegisterExternalState(
        const TStateName& name,
        NTableClient::TTableSchemaPtr stateSchema,
        NTableClient::TTableSchemaPtr keySchema = nullptr);
    TInMemorySimpleExternalStateManagerPtr RegisterExternalState(
        const TStateName& name,
        NTableClient::TTableSchemaPtr stateSchema,
        NTableClient::TTableSchemaPtr keySchema,
        TExternalStateTimestampSpecPtr timestampSpec);

    //! Registers an arbitrary external state joiner under |name| (the name the function passes
    //! to InitExternalStateClient for a read-only TJoinedStateKeyClient). Preload is manual;
    //! Sync and CommitEpoch reset the joiner.
    void RegisterExternalStateJoiner(const TStateName& name, IExternalStateJoinerPtr joiner);

    //! Convenience over RegisterExternalStateJoiner: builds an in-memory simple joiner and
    //! returns it so the test can seed per-key state via GetMutableState before the function runs.
    TInMemorySimpleExternalStateJoinerPtr RegisterExternalStateJoiner(
        const TStateName& name,
        NTableClient::TTableSchemaPtr stateSchema,
        NTableClient::TTableSchemaPtr keySchema = nullptr);
    TInMemorySimpleExternalStateJoinerPtr RegisterExternalStateJoiner(
        const TStateName& name,
        NTableClient::TTableSchemaPtr stateSchema,
        NTableClient::TTableSchemaPtr keySchema,
        TExternalStateTimestampSpecPtr timestampSpec);

    //! Registers an internal state joiner under |name| reading this environment's own
    //! computation's internal state |stateName| (so a test can run the producing function and the
    //! joining function against one environment, then have the joiner read the produced state).
    //! |keySchemaOverride| mirrors the spec's join_on.key_schema_override (null = use the message
    //! key directly). `AutoPreload` is false, so the joining function must call `PreloadKeyStates`
    //! itself. Returns the spec so the test can also place it in the runtime context's spec
    //! (`SetSpec`) for functions that read `GetSpec()->StateJoiners`.
    TStateJoinerSpecPtr RegisterStateJoiner(
        const TStateName& name,
        const TStateName& stateName,
        NTableClient::TTableSchemaPtr keySchemaOverride = nullptr);

    //! Reads back the key state named |name| for |key| after the function ran. Persists
    //! current state (Sync) and reads it through a fresh manager over the same in-memory
    //! tables, so it both verifies persistence and avoids the one-provider-per-name limit
    //! of the live manager.
    template <class TState>
    TState ReadKeyState(const TStateName& name, const TKey& key)
    {
        auto initContext = MakeReloadedInitContext();
        auto client = NConcurrency::WaitFor(initContext->CreateMutableStateKeyClient<TState>(name)).ValueOrThrow();
        NConcurrency::WaitFor(client.PreloadKeyStates(THashSet<TKey>{key})).ThrowOnError();
        return *client.GetState(key);
    }

    template <class TState>
        requires std::derived_from<TState, TRefCounted>
    TIntrusivePtr<TState> ReadRefCountedKeyState(const TStateName& name, const TKey& key)
    {
        auto initContext = MakeReloadedInitContext();
        auto client = NConcurrency::WaitFor(initContext->CreateMutableStateKeyClient<TState>(name)).ValueOrThrow();
        NConcurrency::WaitFor(client.PreloadKeyStates(THashSet<TKey>{key})).ThrowOnError();
        return NYTree::ConvertTo<TIntrusivePtr<TState>>(
            NYson::ConvertToYsonString(*client.GetState(key)));
    }

    //! Reads back external state of type |TState| for |key| from the manager registered under
    //! |name|, after the function ran. Symmetric to ReadKeyState (which reads internal state).
    template <class TState>
    TState ReadExternalKeyState(const TStateName& name, const TKey& key)
    {
        auto it = ExternalManagers_->find(CanonicalizeStateName(name));
        YT_VERIFY(it != ExternalManagers_->end());
        auto holder = DynamicPointerCast<TStateHolder<TState>>(it->second->GetState(key));
        YT_VERIFY(holder);
        return holder->Get();
    }

private:
    using TExternalManagerMap = THashMap<TStateName, IExternalStateManagerPtr>;
    using TExternalJoinerMap = THashMap<TStateName, IExternalStateJoinerPtr>;
    using TStaticResourceMap = THashMap<TResourceId, IResourcePtr>;

    TJobStateManagerContextPtr ManagerContext_;
    TJobStateManagerPtr StateManager_;
    std::shared_ptr<TExternalManagerMap> ExternalManagers_;
    std::shared_ptr<TExternalJoinerMap> ExternalJoiners_;
    std::shared_ptr<TStaticResourceMap> StaticResources_;
    //! The async processors registered since the last InitProcessFunction().
    std::shared_ptr<THashSet<std::string>> AsyncProcessorNames_;
    //! Shared with the init contexts, so a context set after Init reaches the result handlers.
    std::shared_ptr<IRuntimeContextPtr> ResultHandlerContext_;
    NProfiling::TProfiler Profiler_;
    NHttp::IClientPtr HttpClient_;
    NHttp::IClientPtr HttpsClient_;
    NLogging::TLogger Logger_;
    IStatusProfilerPtr StatusProfiler_;
    NClient::NCache::IClientsCachePtr ClientsCache_;
    IInvokerPtr Invoker_;
    IRetryableClientPtr PrimaryRetryableClient_;
    IRuntimeInitContextPtr InitContext_;
    NYTree::IMapNodePtr StaticParametersNode_;
    NYTree::TYsonStructPtr StaticParametersObject_;
    bool ProcessFunctionContextFrozen_ = false;

    std::vector<std::function<void(const IRetryableTransactionPtr&)>> EpochCommits_;

    //! Rebuilds InitContext_ from the current static parameters, profiler and HTTP clients.
    void RebuildInitContext();
    void EnsureProcessFunctionContextMutable() const;

    //! Syncs pending state and returns an init context over a fresh manager bound to the
    //! same in-memory tables.
    IRuntimeInitContextPtr MakeReloadedInitContext();
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTesting
