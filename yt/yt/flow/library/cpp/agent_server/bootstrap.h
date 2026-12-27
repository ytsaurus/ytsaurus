#pragma once

#include "public.h"

#include <yt/yt/core/actions/future.h>

#include <yt/yt/library/fusion/public.h>

namespace NYT::NFlow::NAgentServer {

////////////////////////////////////////////////////////////////////////////////

struct IBootstrap
    : public TRefCounted
{
    virtual TFuture<void> Run() = 0;
};

DEFINE_REFCOUNTED_TYPE(IBootstrap)

IBootstrapPtr CreateFlowAgentBootstrap(
    TFlowAgentBootstrapConfigPtr config,
    NYTree::INodePtr configNode,
    NFusion::IServiceLocatorPtr serviceLocator);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NAgentServer
