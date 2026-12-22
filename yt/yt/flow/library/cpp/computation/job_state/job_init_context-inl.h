#pragma once

#ifndef JOB_INIT_CONTEXT_INL_H_
    #error "Direct inclusion of this file is not allowed, include job_init_context.h"
    // For the sake of sane code completion.
    #include "job_init_context.h"
#endif

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

template <class TStateHolder>
TFuture<TMutableStateKeyClient<TStateHolder>> IJobInitContext::CreateMutableStateKeyClient(const TStateName& name) const
{
    return WithPrefix(name.Underlying())->CreateMutableStateKeyClient<TStateHolder>();
}

template <class TStateHolder>
TFuture<TMutableStateKeyClient<TStateHolder>> IJobInitContext::CreateMutableStateKeyClient(
    const TStateName& name,
    TMutableStateKeyClientOptions options) const
{
    try {
        return WithPrefix(name.Underlying())->DoCreateMutableStateKeyClient<TStateHolder>(options);
    } catch (const std::exception& ex) {
        return MakeFuture<TMutableStateKeyClient<TStateHolder>>(TError(ex));
    }
}

template <class TStateHolder>
TFuture<TMutableStateKeyClient<TStateHolder>> IJobInitContext::CreateMutableStateKeyClient() const
{
    return DoCreateMutableStateKeyClient<TStateHolder>({});
}

template <class TStateHolder>
void IJobInitContext::InitClient(TMutableStateKeyClient<TStateHolder>& client) const
{
    client = NConcurrency::WaitFor(CreateMutableStateKeyClient<TStateHolder>())
        .ValueOrThrow();
}

template <class TStateHolder>
void IJobInitContext::InitClient(TMutableStateKeyClient<TStateHolder>& client, const TStateName& name) const
{
    WithPrefix(name.Underlying())->InitClient<TStateHolder>(client);
}

template <class TStateHolder>
void IJobInitContext::InitClient(
    TMutableStateKeyClient<TStateHolder>& client,
    const TStateName& name,
    TMutableStateKeyClientOptions options) const
{
    client = NConcurrency::WaitFor(CreateMutableStateKeyClient<TStateHolder>(name, options))
        .ValueOrThrow();
}

template <class TStateHolder>
TFuture<TMutableStateKeyClient<TStateHolder>> IJobInitContext::DoCreateMutableStateKeyClient(TMutableStateKeyClientOptions options) const
{
    auto futureProvider = options.AutoPreload
        ? CreateMutableStateKeyProvider(&New<TYsonSerializableStateHolder<TStateHolder>>)
        : CreateMutableStateKeyProviderWithOptions(&New<TYsonSerializableStateHolder<TStateHolder>>, options);
    return std::move(futureProvider)
        .AsUnique()
        .Apply(BIND([] (TErrorOr<IMutableStateKeyProviderPtr>&& result) {
            return TMutableStateKeyClient<TStateHolder>(std::move(result.ValueOrThrow()));
        }));
}

template <CYsonMessage TTask, CYsonMessage TResult>
void IJobInitContext::InitAsyncProcessor(
    TAsyncProcessorHandle<TTask, TResult>& handle,
    TStringBuf name,
    typename TAsyncProcessorHandle<TTask, TResult>::TStart start,
    typename TAsyncProcessorHandle<TTask, TResult>::TResultHandler resultHandler) const
{
    handle = TAsyncProcessorHandle<TTask, TResult>(name, std::move(start), std::move(resultHandler));
    RegisterAsyncProcessor(handle.GetDescriptor());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
