#ifndef RUNTIME_INIT_CONTEXT_INL_H_
    #error "Direct inclusion of this file is not allowed, include runtime_init_context.h"
    // For the sake of sane code completion.
    #include "runtime_init_context.h"
#endif

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

template <class TStateHolder>
TFuture<TMutableStateKeyClient<TStateHolder>> IRuntimeInitContext::CreateMutableStateKeyClient(const TStateName& name) const
{
    return WithPrefix(name.Underlying())->CreateMutableStateKeyClient<TStateHolder>();
}

template <class TStateHolder>
TFuture<TMutableStateKeyClient<TStateHolder>> IRuntimeInitContext::CreateMutableStateKeyClient(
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
TFuture<TMutableStateKeyClient<TStateHolder>> IRuntimeInitContext::CreateMutableStateKeyClient() const
{
    return DoCreateMutableStateKeyClient<TStateHolder>({});
}

template <class TStateHolder>
TFuture<TMutableStateKeyClient<TStateHolder>> IRuntimeInitContext::DoCreateMutableStateKeyClient(
    TMutableStateKeyClientOptions options) const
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

template <class TStateHolder>
void IRuntimeInitContext::InitClient(TMutableStateKeyClient<TStateHolder>& client) const
{
    client = NConcurrency::WaitFor(CreateMutableStateKeyClient<TStateHolder>()).ValueOrThrow();
}

template <class TStateHolder>
void IRuntimeInitContext::InitClient(TMutableStateKeyClient<TStateHolder>& client, const TStateName& name) const
{
    WithPrefix(name.Underlying())->InitClient<TStateHolder>(client);
}

template <class TStateHolder>
void IRuntimeInitContext::InitClient(
    TMutableStateKeyClient<TStateHolder>& client,
    const TStateName& name,
    TMutableStateKeyClientOptions options) const
{
    client = NConcurrency::WaitFor(CreateMutableStateKeyClient<TStateHolder>(name, options))
        .ValueOrThrow();
}

template <class TStateHolder>
TFuture<TJoinedStateKeyClient<TStateHolder>> IRuntimeInitContext::CreateJoinedStateKeyClient() const
{
    return CreateJoinedStateKeyProvider(&New<TYsonSerializableStateHolder<TStateHolder>>)
        .AsUnique()
        .Apply(BIND([] (TErrorOr<IJoinedStateKeyProviderPtr>&& result) {
            return TJoinedStateKeyClient<TStateHolder>(std::move(result.ValueOrThrow()));
        }));
}

template <class TStateHolder>
void IRuntimeInitContext::InitClient(TJoinedStateKeyClient<TStateHolder>& client) const
{
    client = NConcurrency::WaitFor(CreateJoinedStateKeyClient<TStateHolder>()).ValueOrThrow();
}

template <class TStateHolder>
void IRuntimeInitContext::InitClient(TJoinedStateKeyClient<TStateHolder>& client, const TStateName& name) const
{
    WithPrefix(name.Underlying())->InitClient<TStateHolder>(client);
}

template <class TStateHolder>
void IRuntimeInitContext::InitExternalStateClient(TMutableStateKeyClient<TStateHolder>& client) const
{
    auto manager = GetExternalStateManagerOrThrow(GetPrefix());
    client = TMutableStateKeyClient<TStateHolder>(std::move(manager));
}

template <class TStateHolder>
void IRuntimeInitContext::InitExternalStateClient(TJoinedStateKeyClient<TStateHolder>& client) const
{
    auto joiner = GetExternalStateJoinerOrThrow(GetPrefix());
    if constexpr (std::is_void_v<TStateHolder>) {
        joiner->ValidateStateClass(typeid(TStateHolder));
    }
    client = TJoinedStateKeyClient<TStateHolder>(std::move(joiner));
}

template <class TStateHolder>
void IRuntimeInitContext::InitExternalStateClient(TMutableStateKeyClient<TStateHolder>& client, const TStateName& name) const
{
    WithPrefix(name.Underlying())->InitExternalStateClient<TStateHolder>(client);
}

template <class TStateHolder>
void IRuntimeInitContext::InitExternalStateClient(TJoinedStateKeyClient<TStateHolder>& client, const TStateName& name) const
{
    WithPrefix(name.Underlying())->InitExternalStateClient<TStateHolder>(client);
}

template <class T>
TIntrusivePtr<T> IRuntimeInitContext::GetParameters() const
{
    auto object = GetParametersObject();
    if (!object) {
        // The spec names no processing function (possible only under the test environment):
        // the static block is absent and defaults apply.
        return New<T>();
    }
    auto parameters = DynamicPointerCast<T>(object);
    THROW_ERROR_EXCEPTION_UNLESS(parameters,
        "Static function parameters type mismatch: requested %Qv, registered %Qv",
        TypeName<T>(),
        TypeName(*object));
    return parameters;
}

template <CYsonMessage TTask, CYsonMessage TResult>
void IRuntimeInitContext::InitAsyncProcessor(
    TAsyncProcessorHandle<TTask, TResult>& handle,
    TStringBuf name,
    typename TAsyncProcessorHandle<TTask, TResult>::TStart start,
    typename TAsyncProcessorHandle<TTask, TResult>::TProcessFunctionResultHandler resultHandler) const
{
    THROW_ERROR_EXCEPTION_UNLESS(resultHandler, "Result handler of async processor %Qv is null", name);

    handle = TAsyncProcessorHandle<TTask, TResult>(
        name,
        std::move(start),
        BIND_NO_PROPAGATE([resultHandler = std::move(resultHandler), this_ = MakeStrong(this)] (
            const TCompletedAsyncTask<TTask, TResult>& completedTask,
            IOutputCollectorPtr output) {
            resultHandler(completedTask, output, this_->GetResultHandlerContext());
        }));
    RegisterAsyncProcessor(handle.GetDescriptor());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
