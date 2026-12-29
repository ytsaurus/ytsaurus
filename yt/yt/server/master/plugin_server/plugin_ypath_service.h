#pragma once

#include <yt/yt/server/master/cell_master/public.h>

#include <yt/yt/client/cypress_client/public.h>

#include <yt/yt/core/rpc/public.h>

#include <yt/yt/core/ytree/public.h>

namespace NYT::NPluginServer {

////////////////////////////////////////////////////////////////////////////////

struct TPluginYPathServiceOptions
{
    NRpc::IChannelPtr Channel;
    TGuid PluginId;
    TDuration Timeout;
};

NYTree::IYPathServicePtr CreatePluginYPathService(
    NCellMaster::TBootstrap* bootstrap,
    NCypressClient::TNodeId nodeId,
    TPluginYPathServiceOptions options);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPluginServer
