#pragma once

#include "async_processor.h"
#include "public.h"

#include <yt/yt/flow/library/cpp/common/external_state_manager.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/state.h>
#include <yt/yt/flow/library/cpp/common/state_client.h>

#include <yt/yt/library/profiling/sensor.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/public.h>

#include <yt/yt/core/http/public.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

//! Init-time context handed to IProcessFunction::Init. Creates the function's state key
//! clients and exposes its static parameters.
struct IRuntimeInitContext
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
    TFuture<TJoinedStateKeyClient<TStateHolder>> CreateJoinedStateKeyClient() const;

    template <class TStateHolder>
    void InitClient(TJoinedStateKeyClient<TStateHolder>& client) const;

    template <class TStateHolder>
    void InitClient(TJoinedStateKeyClient<TStateHolder>& client, const TStateName& name) const;

    //! Looks up an external state manager declared in
    //! ``TComputationSpec::ExternalStateManagers[GetPrefix()]`` and wraps it in a typed key
    //! client. Throws if the prefix is not declared, or if the registered state class does
    //! not match ``TStateHolder``.
    template <class TStateHolder>
    void InitExternalStateClient(TMutableStateKeyClient<TStateHolder>& client) const;

    template <class TStateHolder>
    void InitExternalStateClient(TJoinedStateKeyClient<TStateHolder>& client) const;

    template <class TStateHolder>
    void InitExternalStateClient(TMutableStateKeyClient<TStateHolder>& client, const TStateName& name) const;

    template <class TStateHolder>
    void InitExternalStateClient(TJoinedStateKeyClient<TStateHolder>& client, const TStateName& name) const;

    //! Initializes |handle| as the async processor |name|: |start| runs its tasks, |resultHandler| processes
    //! their results. The callbacks live until the job stops, so bind methods with #Unretained().
    //! The limits are in #TDynamicComputationSpec::AsyncProcessors.
    template <CYsonMessage TTask, CYsonMessage TResult>
    void InitAsyncProcessor(
        TAsyncProcessorHandle<TTask, TResult>& handle,
        TStringBuf name,
        typename TAsyncProcessorHandle<TTask, TResult>::TStart start,
        typename TAsyncProcessorHandle<TTask, TResult>::TProcessFunctionResultHandler resultHandler) const;

    //! The static ``function_parameters`` as the YSON struct |T| the function registered (defaults
    //! applied if absent). |T| must match the registered static-parameters type (throws otherwise).
    template <class T>
    TIntrusivePtr<T> GetParameters() const;

    //! Raw ``function_parameters`` map from the static computation spec (never null; an empty
    //! map when the block is absent). Prefer the typed GetParameters<T>() helper.
    virtual NYTree::IMapNodePtr GetParametersNode() const = 0;

    //! The static ``function_parameters`` block parsed into the registered YSON struct (defaults
    //! applied), parsed once at job init. The test environment serves the struct supplied via
    //! SetStaticParameters instead; null when none was set (possible only there).
    virtual NYTree::TYsonStructPtr GetParametersObject() const = 0;

    //! Returns a resource the hosting computation declared in its
    //! ``required_resource_ids`` (worker side). Throws if the resource is not found there.
    //! String literals convert implicitly (TResourceId is a semi-strong typedef).
    virtual IResourcePtr GetStaticResource(const TResourceId& resourceId) const = 0;

    //! The computation profiler, tagged with |computation_id| and stable across hosting modes.
    virtual NProfiling::TProfiler GetProfiler() const = 0;

    //! The owning computation's tracer, or null when the host provides none.
    //! Creating an epoch part requires an active epoch on the computation's serialized invoker.
    virtual IComputationTracerPtr GetComputationTracer() const = 0;

    //! The hosting process' shared plain-HTTP client, running on its HTTP poller
    //! (the worker's in process, the companion's out of process). Throws where no
    //! client was configured.
    virtual NHttp::IClientPtr GetHttpClient() const = 0;
    virtual NHttp::IClientPtr GetHttpsClient() const = 0;

    //! Id of the computation this function instance serves; fixed for the instance's lifetime.
    virtual TComputationId GetComputationId() const = 0;

    //! Id of the partition this function instance serves; fixed for the instance's lifetime.
    virtual TPartitionId GetPartitionId() const = 0;

    virtual TFuture<IMutableStateKeyProviderPtr> CreateMutableStateKeyProvider(std::function<IStateHolderPtr()> ctor) const = 0;

    //! The default implementation supports automatic preload only.
    virtual TFuture<IMutableStateKeyProviderPtr> CreateMutableStateKeyProviderWithOptions(
        std::function<IStateHolderPtr()> ctor,
        TMutableStateKeyClientOptions options) const;
    virtual TFuture<IJoinedStateKeyProviderPtr> CreateJoinedStateKeyProvider(std::function<IStateHolderPtr()> ctor) const = 0;

    virtual IInitContextPtr AsPartition() const = 0;
    virtual IInitContextPtr AsKey(TKey key) const = 0;

    virtual IRuntimeInitContextPtr WithPrefix(TStringBuf prefix) const = 0;
    virtual const TStateName& GetPrefix() const = 0;

protected:
    virtual IExternalStateManagerPtr GetExternalStateManagerOrThrow(const TStateName& name) const = 0;
    virtual IExternalStateJoinerPtr GetExternalStateJoinerOrThrow(const TStateName& name) const = 0;

    //! Throws by default: only a host that processes the results of async processors has them.
    virtual void RegisterAsyncProcessor(TAsyncProcessorDescriptorPtr descriptor) const;

    //! The runtime context for the result handlers of the async processors that this context registered,
    //! brought up to the current epoch. Called by the host in the epoch loop, right before each handler.
    virtual IRuntimeContextPtr GetResultHandlerContext() const;

    //! Resolves |name| in |context| for init-context wrappers.
    static IExternalStateJoinerPtr ForwardExternalStateJoiner(
        const IRuntimeInitContextPtr& context,
        const TStateName& name);

private:
    template <class TStateHolder>
    TFuture<TMutableStateKeyClient<TStateHolder>> DoCreateMutableStateKeyClient(TMutableStateKeyClientOptions options) const;
};

DEFINE_REFCOUNTED_TYPE(IRuntimeInitContext)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow

#define RUNTIME_INIT_CONTEXT_INL_H_
#include "runtime_init_context-inl.h"
#undef RUNTIME_INIT_CONTEXT_INL_H_
