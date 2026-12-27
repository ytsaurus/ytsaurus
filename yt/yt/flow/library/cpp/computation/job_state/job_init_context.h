#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/common/async_processor.h>
#include <yt/yt/flow/library/cpp/common/external_state_manager.h>
#include <yt/yt/flow/library/cpp/common/state.h>
#include <yt/yt/flow/library/cpp/common/state_client.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

struct IJobInitContext
    : public TRefCounted
{
public:
    template <class TStateHolder>
    TFuture<TMutableStateKeyClient<TStateHolder>> CreateMutableStateKeyClient(const TStateName& name) const;

    template <class TStateHolder>
    TFuture<TMutableStateKeyClient<TStateHolder>> CreateMutableStateKeyClient(
        const TStateName& name,
        TMutableStateKeyClientOptions options) const;

    template <class TStateHolder>
    TFuture<TMutableStateKeyClient<TStateHolder>> CreateMutableStateKeyClient() const;

    template <class TStateHolder>
    void InitClient(TMutableStateKeyClient<TStateHolder>& client) const;

    template <class TStateHolder>
    void InitClient(TMutableStateKeyClient<TStateHolder>& client, const TStateName& name) const;

    template <class TStateHolder>
    void InitClient(
        TMutableStateKeyClient<TStateHolder>& client,
        const TStateName& name,
        TMutableStateKeyClientOptions options) const;

    //! Read-only join over another computation's internal state, declared in
    //! ``TComputationSpec::StateJoiners[GetPrefix()]``. ``TStateHolder`` must match the target
    //! computation's state type.
    template <class TStateHolder>
    TFuture<TJoinedStateKeyClient<TStateHolder>> CreateJoinedStateKeyClient() const
    {
        return CreateJoinedStateKeyProvider(&New<TYsonSerializableStateHolder<TStateHolder>>)
            .AsUnique()
            .Apply(BIND([] (TErrorOr<IJoinedStateKeyProviderPtr>&& result) {
                return TJoinedStateKeyClient<TStateHolder>(std::move(result.ValueOrThrow()));
            }));
    }

    template <class TStateHolder>
    void InitClient(TJoinedStateKeyClient<TStateHolder>& client) const
    {
        client = NConcurrency::WaitFor(CreateJoinedStateKeyClient<TStateHolder>()).ValueOrThrow();
    }

    template <class TStateHolder>
    void InitClient(TJoinedStateKeyClient<TStateHolder>& client, const TStateName& name) const
    {
        WithPrefix(name.Underlying())->InitClient<TStateHolder>(client);
    }

    //! Looks up an external state manager declared in
    //! ``TComputationSpec::ExternalStateManagers[GetPrefix()]`` and wraps it in a typed key
    //! client. Throws if the prefix is not declared, or if the registered state class does
    //! not match ``TStateHolder`` (validated by ``IExternalStateManager::ValidateStateClass``).
    template <class TStateHolder>
    void InitExternalStateClient(TMutableStateKeyClient<TStateHolder>& client) const
    {
        auto manager = GetExternalStateManagerOrThrow(GetPrefix());
        client = TMutableStateKeyClient<TStateHolder>(std::move(manager));
    }

    template <class TStateHolder>
    void InitExternalStateClient(TJoinedStateKeyClient<TStateHolder>& client) const
    {
        auto joiner = GetExternalStateJoinerOrThrow(GetPrefix());
        if constexpr (std::is_void_v<TStateHolder>) {
            joiner->ValidateStateClass(typeid(TStateHolder));
        }
        client = TJoinedStateKeyClient<TStateHolder>(std::move(joiner));
    }

    //! Convenience wrapper: ``InitExternalStateClient(client, name)`` is equivalent to
    //! ``WithPrefix(name.Underlying())->InitExternalStateClient(client)``. Looks up the manager/joiner
    //! under the resulting prefix (i.e., ``GetPrefix() + normalized(name)``).
    template <class TStateHolder>
    void InitExternalStateClient(TMutableStateKeyClient<TStateHolder>& client, const TStateName& name) const
    {
        WithPrefix(name.Underlying())->InitExternalStateClient<TStateHolder>(client);
    }

    template <class TStateHolder>
    void InitExternalStateClient(TJoinedStateKeyClient<TStateHolder>& client, const TStateName& name) const
    {
        WithPrefix(name.Underlying())->InitExternalStateClient<TStateHolder>(client);
    }

    //! Looks up an external state manager declared in
    //! ``TComputationSpec::ExternalStateManagers[GetPrefix() + normalized(name)]`` and asks it
    //! for a companion state adapter. Throws if the name is not declared or if the manager
    //! class does not provide an adapter.
    ICompanionStateAdapterPtr CreateCompanionStateAdapter(const TStateName& name) const;

    //! Joiner counterpart of #CreateCompanionStateAdapter; the returned adapter is read-only.
    ICompanionStateAdapterPtr CreateJoinedCompanionStateAdapter(const TStateName& name) const;

    //! Initializes |handle| as the async processor |name|: |start| runs its tasks, |resultHandler| processes
    //! their results. The callbacks live until the job stops, so bind methods with #Unretained().
    //! The limits are in #TDynamicComputationSpec::AsyncProcessors.
    template <CYsonMessage TTask, CYsonMessage TResult>
    void InitAsyncProcessor(
        TAsyncProcessorHandle<TTask, TResult>& handle,
        TStringBuf name,
        typename TAsyncProcessorHandle<TTask, TResult>::TStart start,
        typename TAsyncProcessorHandle<TTask, TResult>::TResultHandler resultHandler) const;

    //! Throws by default: only a computation that processes the results of async processors has them.
    virtual void RegisterAsyncProcessor(TAsyncProcessorDescriptorPtr descriptor) const;

    virtual TFuture<IMutableStateKeyProviderPtr> CreateMutableStateKeyProvider(std::function<IStateHolderPtr()> ctor) const = 0;

    //! The default implementation supports automatic preload only.
    virtual TFuture<IMutableStateKeyProviderPtr> CreateMutableStateKeyProviderWithOptions(
        std::function<IStateHolderPtr()> ctor,
        TMutableStateKeyClientOptions options) const;
    virtual TFuture<IJoinedStateKeyProviderPtr> CreateJoinedStateKeyProvider(std::function<IStateHolderPtr()> ctor) const = 0;

    virtual IInitContextPtr AsPartition() const = 0;
    virtual IInitContextPtr AsKey(TKey key) const = 0;

    virtual IJobInitContextPtr WithPrefix(TStringBuf prefix) const = 0;
    virtual const TStateName& GetPrefix() const = 0;

protected:
    virtual IExternalStateManagerPtr GetExternalStateManagerOrThrow(const TStateName& name) const = 0;
    virtual IExternalStateJoinerPtr GetExternalStateJoinerOrThrow(const TStateName& name) const = 0;

private:
    template <class TStateHolder>
    TFuture<TMutableStateKeyClient<TStateHolder>> DoCreateMutableStateKeyClient(TMutableStateKeyClientOptions options) const;
};

DEFINE_REFCOUNTED_TYPE(IJobInitContext);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow

#define JOB_INIT_CONTEXT_INL_H_
#include "job_init_context-inl.h"
#undef JOB_INIT_CONTEXT_INL_H_
