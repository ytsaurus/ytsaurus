#pragma once

#include <yt/yt/library/plugin/proto/plugin_service.pb.h>

#include <yt/yt/core/rpc/client.h>

namespace NYT::NPlugin {

////////////////////////////////////////////////////////////////////////////////

class TPluginServiceProxy
    : public NRpc::TProxyBase
{
public:
    DEFINE_RPC_PROXY(TPluginServiceProxy, PluginService);

    DEFINE_RPC_PROXY_METHOD(NProto, Create);
    DEFINE_RPC_PROXY_METHOD(NProto, Remove);
    DEFINE_RPC_PROXY_METHOD(NProto, Copy);
    DEFINE_RPC_PROXY_METHOD(NProto, Move);
    DEFINE_RPC_PROXY_METHOD(NProto, Execute);
    DEFINE_RPC_PROXY_METHOD(NProto, Get);
    DEFINE_RPC_PROXY_METHOD(NProto, List);
    DEFINE_RPC_PROXY_METHOD(NProto, Exists);
    DEFINE_RPC_PROXY_METHOD(NProto, Set);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPlugin
