#include "internal_api_service_proxy.h"

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/core/rpc/helpers.h>

namespace NYT::NApi::NInternalProxy {

////////////////////////////////////////////////////////////////////////////////

TInternalApiServiceProxy CreateInternalApiServiceProxy(const NNative::IClientPtr& client)
{
    auto channel = client->GetNativeConnection()->GetCypressProxyChannel();
    THROW_ERROR_EXCEPTION_UNLESS(channel, "Cypress proxy is not configured for the Internal API");

    const auto& options = client->GetOptions();
    channel = NRpc::CreateAuthenticatedChannel(std::move(channel), options.GetAuthenticationIdentity());
    if (const auto& wrapper = options.ChannelWrapper) {
        channel = wrapper(std::move(channel));
    }

    return TInternalApiServiceProxy(std::move(channel));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NApi::NInternalProxy
