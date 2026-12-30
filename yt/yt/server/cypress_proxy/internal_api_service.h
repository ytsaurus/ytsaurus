#pragma once

#include "public.h"

#include <yt/yt/core/rpc/public.h>

namespace NYT::NCypressProxy {

////////////////////////////////////////////////////////////////////////////////

NRpc::IServicePtr CreateInternalApiService(
    IBootstrap* bootstrap,
    NRpc::IChannelPtr localChannel);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressProxy
