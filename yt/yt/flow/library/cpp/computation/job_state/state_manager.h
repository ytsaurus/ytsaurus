#pragma once

#include "public.h"

#include "job_init_context.h"
#include "state_providers.h"

#include <yt/yt/flow/library/cpp/computation/public.h>

#include <yt/yt/flow/library/cpp/common/init_context.h>
#include <yt/yt/flow/library/cpp/common/state.h>
#include <yt/yt/flow/library/cpp/misc/public.h>
#include <yt/yt/flow/library/cpp/status_profiler/public.h>
#include <yt/yt/flow/library/cpp/tables/key_states.h>
#include <yt/yt/flow/library/cpp/tables/public.h>

#include <yt/yt/client/api/public.h>
#include <yt/yt/client/cache/public.h>
#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/core/actions/public.h>

#include <functional>
#include <optional>
#include <string>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

struct TJobStateManagerContext
    : public TRefCounted
{
    TComputationId ComputationId;
    TPartitionId PartitionId;
    TJobStateCachePtr StateCache; // nullable = cache disabled
    std::function<std::optional<TUniqueSeqNo>()> EpochUniqueSeqNoProvider;
    TLoadThroughputThrottlerPtr LoadThroughputThrottler;
    NLogging::TLogger Logger;
    NProfiling::TProfiler Profiler;
    IStatusProfilerPtr StatusProfiler;
    IInvokerPtr SerializedInvoker;
    NTables::IKeyStatesPtr KeyStates;
    NTables::IPartitionStatesPtr PartitionStates;

    NClient::NCache::IClientsCachePtr ClientsCache;
    NYPath::TRichYPath PipelinePath;

    NTableClient::TTableSchemaPtr KeySchema;
    IPayloadConverterCachePtr ConverterCache;
    THashMap<TResourceId, IResourcePtr> StaticResources;

    THashMap<TStateName, TExternalStateManagerSpecPtr> ExternalStateManagers;
    THashMap<TStateName, TExternalStateJoinerSpecPtr> ExternalStateJoiners;
    THashMap<TStateName, TStateJoinerSpecPtr> StateJoiners;
};

DEFINE_REFCOUNTED_TYPE(TJobStateManagerContext);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicJobStateManagerContext
    : public TRefCounted
{
    TDynamicStateManagerSpecPtr StateManager;

    THashMap<TStateName, TDynamicExternalStateManagerSpecPtr> ExternalStateManagers;
    THashMap<TStateName, TDynamicExternalStateJoinerSpecPtr> ExternalStateJoiners;
    THashMap<TStateName, TDynamicStateJoinerSpecPtr> StateJoiners;
};

DEFINE_REFCOUNTED_TYPE(TDynamicJobStateManagerContext);

////////////////////////////////////////////////////////////////////////////////

// Keeps all created clients internally.
class TJobStateManager
    : public TRefCounted
{
public:
    TJobStateManager(
        TJobStateManagerContextPtr context,
        TDynamicJobStateManagerContextPtr dynamicContext);

    void Reconfigure(TDynamicJobStateManagerContextPtr dynamicContext);

    TFuture<NTables::IKeyStates::TListResult> ListKeyStates(
        NTables::IKeyStates::TTableKeyFilter filter,
        i64 limit,
        std::optional<TSystemTimestamp> timestampUpperBound = std::nullopt,
        std::optional<NTables::IKeyStates::TTableKey> offsetExclusive = std::nullopt) const;

    bool HasPreloadCallbacks() const;
    TFuture<void> PreloadKeyStates(const IInputContextPtr& inputContext);
    void Sync(IRetryableTransactionPtr transaction);
    void ErasePartitionState(IRetryableTransactionPtr transaction, const TStateName& name);

    //! Unregisters state providers and releases external managers and joiners without flushing them.
    void Clear();

    //! The context registers async processors with |asyncProcessorManager|.
    IJobInitContextPtr CreateContext(TStateName prefix = "", TAsyncProcessorManagerPtr asyncProcessorManager = nullptr);

    TFuture<IMutableStateProviderPtr> CreatePartitionMutableStateProvider(TStateName path, std::function<IStateHolderPtr()> ctor);
    TFuture<IMutableStateProviderPtr> CreateKeyMutableStateProvider(TKey key, TStateName path, std::function<IStateHolderPtr()> ctor);
    TFuture<IMutableStateKeyProviderPtr> CreateMutableStateKeyProvider(
        TStateName path,
        std::function<IStateHolderPtr()> ctor,
        TMutableStateKeyClientOptions options = {});
    TFuture<IJoinedStateKeyProviderPtr> CreateJoinedStateKeyProvider(TStateName name, std::function<IStateHolderPtr()> ctor);

    IExternalStateManagerPtr GetExternalStateManagerOrThrow(const TStateName& name) const;
    IExternalStateJoinerPtr GetExternalStateJoinerOrThrow(const TStateName& name) const;

    const THashMap<TStateName, IExternalStateManagerPtr>& GetExternalStateManagers() const;
    const THashMap<TStateName, IExternalStateJoinerPtr>& GetExternalStateJoiners() const;

    //! Preloads the given visitor-driven joiners with their visit keys, bypassing the
    //! message-driven AutoPreload loop. Each entry maps a joiner name to the keys of the
    //! visits its bound stream delivered this epoch; joiners absent from |joinerKeys| are
    //! not touched.
    TFuture<void> PreloadVisitorDrivenJoiners(const THashMap<TStateName, THashSet<TKey>>& joinerKeys);

private:
    const TJobStateManagerContextPtr Context_;
    TDynamicStateManagerSpecPtr DynamicSpec_;

    THashMap<TStateName, TWeakPtr<TPartitionMutableStateProvider>> PartitionMutableStateProviders_;
    THashMap<std::pair<TKey, TStateName>, TWeakPtr<TKeyMutableStateProvider>> KeyMutableStateProviders_;
    THashMap<TStateName, TWeakPtr<TJobMutableStateKeyProvider>> MutableStateKeyProviders_;
    THashMap<TStateName, TWeakPtr<TJobJoinedStateKeyProvider>> JoinedStateKeyProviders_;
    THashMap<TStateName, TDynamicStateJoinerSpecPtr> DynamicStateJoiners_;

    THashMap<TStateName, IExternalStateManagerPtr> ExternalStateManagers_;
    THashMap<TStateName, IExternalStateJoinerPtr> ExternalStateJoiners_;

private:
    TJobStateClientContextPtr CreateStateClientContext(const TStateName& path) const;
    TJobStateClientContextPtr CreateStateJoinerClientContext(const TStateName& name, const TStateJoinerSpecPtr& spec) const;
    TDynamicStateSpecPtr GetDynamicSpec(const TStateName& path) const;

    static THashMap<TStateName, IExternalStateManagerPtr> CreateExternalStateManagers(
        const TJobStateManagerContextPtr& context,
        const TDynamicJobStateManagerContextPtr& dynamicContext);
    static THashMap<TStateName, IExternalStateJoinerPtr> CreateExternalStateJoiners(
        const TJobStateManagerContextPtr& context,
        const TDynamicJobStateManagerContextPtr& dynamicContext);

    static TExternalStateManagerContextPtr CreateExternalStateManagerContext(
        const TJobStateManagerContextPtr& context,
        const TStateName& name,
        const TExternalStateManagerSpecPtr& spec);
    static TExternalStateJoinerContextPtr CreateExternalStateJoinerContext(
        const TJobStateManagerContextPtr& context,
        const TStateName& name,
        const TExternalStateJoinerSpecPtr& spec);
};

DEFINE_REFCOUNTED_TYPE(TJobStateManager);

////////////////////////////////////////////////////////////////////////////////

class TJobInitContext
    : public IJobInitContext
{
public:
    TJobInitContext(
        TJobStateManagerPtr stateManager,
        TStateName prefix = "",
        TAsyncProcessorManagerPtr asyncProcessorManager = nullptr);

    TFuture<IMutableStateKeyProviderPtr> CreateMutableStateKeyProvider(std::function<IStateHolderPtr()> ctor) const override;
    TFuture<IMutableStateKeyProviderPtr> CreateMutableStateKeyProviderWithOptions(
        std::function<IStateHolderPtr()> ctor,
        TMutableStateKeyClientOptions options) const override;
    TFuture<IJoinedStateKeyProviderPtr> CreateJoinedStateKeyProvider(std::function<IStateHolderPtr()> ctor) const override;

    IInitContextPtr AsPartition() const override;
    IInitContextPtr AsKey(TKey key) const override;

    IJobInitContextPtr WithPrefix(TStringBuf prefix) const override;
    const TStateName& GetPrefix() const override;

    void RegisterAsyncProcessor(TAsyncProcessorDescriptorPtr descriptor) const override;

protected:
    IExternalStateManagerPtr GetExternalStateManagerOrThrow(const TStateName& name) const override;
    IExternalStateJoinerPtr GetExternalStateJoinerOrThrow(const TStateName& name) const override;

private:
    const TJobStateManagerPtr StateManager_;
    const TStateName Prefix_;
    const TAsyncProcessorManagerPtr AsyncProcessorManager_;
};

using TJobInitContextPtr = TIntrusivePtr<TJobInitContext>;

////////////////////////////////////////////////////////////////////////////////

class TKeyInitContext
    : public IInitContext
{
public:
    TKeyInitContext(
        TJobStateManagerPtr stateManager,
        TStateName prefix,
        TKey key);

    TFuture<IMutableStateProviderPtr> CreateMutableStateProvider(std::function<IStateHolderPtr()> ctor) const override;

    IInitContextPtr WithPrefix(TStringBuf prefix) const override;
    const TStateName& GetPrefix() const override;

private:
    const TJobStateManagerPtr StateManager_;
    const TStateName Prefix_;
    const TKey Key_;
};

using TKeyInitContextPtr = TIntrusivePtr<TKeyInitContext>;

////////////////////////////////////////////////////////////////////////////////

class TPartitionInitContext
    : public IInitContext
{
public:
    TPartitionInitContext(
        TJobStateManagerPtr stateManager,
        TStateName prefix);

    TFuture<IMutableStateProviderPtr> CreateMutableStateProvider(std::function<IStateHolderPtr()> ctor) const override;

    IInitContextPtr WithPrefix(TStringBuf prefix) const override;
    const TStateName& GetPrefix() const override;

private:
    const TJobStateManagerPtr StateManager_;
    const TStateName Prefix_;
};

using TPartitionInitContextPtr = TIntrusivePtr<TPartitionInitContext>;

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
