#include "job_init_context.h"

#include <yt/yt/core/misc/error.h>

#include <util/system/type_name.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

ICompanionStateAdapterPtr IJobInitContext::CreateCompanionStateAdapter(const TStateName& name) const
{
    auto context = WithPrefix(name.Underlying());
    auto manager = context->GetExternalStateManagerOrThrow(context->GetPrefix());
    auto adapter = manager->CreateCompanionAdapter(context->GetPrefix());
    THROW_ERROR_EXCEPTION_UNLESS(adapter,
        "External state manager for state %Qv does not support companion computations",
        context->GetPrefix())
        .With("manager_class", TypeName(*manager));
    return adapter;
}

ICompanionStateAdapterPtr IJobInitContext::CreateJoinedCompanionStateAdapter(const TStateName& name) const
{
    auto context = WithPrefix(name.Underlying());
    auto joiner = context->GetExternalStateJoinerOrThrow(context->GetPrefix());
    auto adapter = joiner->CreateCompanionAdapter(context->GetPrefix());
    THROW_ERROR_EXCEPTION_UNLESS(adapter,
        "External state joiner for state %Qv does not support companion computations",
        context->GetPrefix())
        .With("joiner_class", TypeName(*joiner));
    return adapter;
}

TFuture<IMutableStateKeyProviderPtr> IJobInitContext::CreateMutableStateKeyProviderWithOptions(
    std::function<IStateHolderPtr()> ctor,
    TMutableStateKeyClientOptions options) const
{
    if (!options.AutoPreload) {
        return MakeFuture<IMutableStateKeyProviderPtr>(TError("Manual preload for built-in keyed state is not supported by this host")
                .With("state_name", GetPrefix()));
    }
    return CreateMutableStateKeyProvider(std::move(ctor));
}

void IJobInitContext::RegisterAsyncProcessor(TAsyncProcessorDescriptorPtr descriptor) const
{
    THROW_ERROR_EXCEPTION("Async processors are not supported by this computation")
        .With("async_processor", descriptor->Name);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
