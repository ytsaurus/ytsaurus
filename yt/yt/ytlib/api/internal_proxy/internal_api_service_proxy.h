#pragma once

#include <yt/yt/ytlib/api/native/public.h>

#include <yt/yt/ytlib/queue_client/proto/queue_export.pb.h>

#include <yt/yt/ytlib/tablet_client/proto/master_tablet_service.pb.h>

#include <yt/yt/core/rpc/client.h>

namespace NYT::NApi::NInternalProxy {

////////////////////////////////////////////////////////////////////////////////

class TInternalApiServiceProxy
    : public NRpc::TProxyBase
{
public:
    DEFINE_RPC_PROXY(TInternalApiServiceProxy, InternalApiService,
        .SetProtocolVersion(1));

    DEFINE_RPC_PROXY_METHOD(NTabletClient::NProto, GetTableBalancingAttributes);
    DEFINE_RPC_PROXY_METHOD(NQueueClient::NProto, ExportQueueIntoStaticTable);
};

////////////////////////////////////////////////////////////////////////////////

//! Creates a proxy of the internal API service of the cypress proxies of the #client's cluster.
//! Requests are authenticated as the #client's user.
TInternalApiServiceProxy CreateInternalApiServiceProxy(const NNative::IClientPtr& client);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NApi::NInternalProxy
