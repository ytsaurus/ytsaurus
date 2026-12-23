#pragma once

#include "public.h"

#include <yt/yt/core/rpc/service.h>

namespace NYT::NFlow::NWorker {

////////////////////////////////////////////////////////////////////////////////

struct IMessageService
    : public virtual NRpc::IService
{
    virtual void Reconfigure(const TDynamicMessageDistributorSpec& spec) = 0;
};

DEFINE_REFCOUNTED_TYPE(IMessageService);

////////////////////////////////////////////////////////////////////////////////

IMessageServicePtr CreateMessageService(
    IInputManagerPtr inputManager,
    IJobDirectoryPtr jobDirectory,
    NRpc::IAuthenticatorPtr authenticator,
    TStreamSpecStoragePtr streamSpecStorage,
    IInvokerPtr invoker);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
