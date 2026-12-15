#include "runtime_init_context.h"

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

TFuture<IMutableStateKeyProviderPtr> IRuntimeInitContext::CreateMutableStateKeyProviderWithOptions(
    std::function<IStateHolderPtr()> ctor,
    TMutableStateKeyClientOptions options) const
{
    if (!options.AutoPreload) {
        return MakeFuture<IMutableStateKeyProviderPtr>(TError("Manual preload for built-in keyed state is not supported by this host")
                .With("state_name", GetPrefix()));
    }
    return CreateMutableStateKeyProvider(std::move(ctor));
}

void IRuntimeInitContext::RegisterAsyncProcessor(TAsyncProcessorDescriptorPtr descriptor) const
{
    THROW_ERROR_EXCEPTION("Async processors are not supported by this host of the process function")
        .With("async_processor", descriptor->Name);
}

IRuntimeContextPtr IRuntimeInitContext::GetResultHandlerContext() const
{
    THROW_ERROR_EXCEPTION("Async processors are not supported by this host of the process function");
}

IExternalStateJoinerPtr IRuntimeInitContext::ForwardExternalStateJoiner(
    const IRuntimeInitContextPtr& context,
    const TStateName& name)
{
    return context->GetExternalStateJoinerOrThrow(name);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
