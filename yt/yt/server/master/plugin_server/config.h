#pragma once

#include "public.h"

#include <yt/yt/core/rpc/public.h>

#include <yt/yt/core/ytree/yson_struct.h>

namespace NYT::NPluginServer {

////////////////////////////////////////////////////////////////////////////////

struct TPluginTypeConfig
    : public NYTree::TYsonStruct
{
    //! Either an address string or a service discovery endpoint set configuration.
    NYTree::INodePtr RemoteAddress;

    bool SupportsCopy;
    bool SupportsMove;

    NRpc::TBalancingChannelConfigPtr GetChannelConfig(
        const NYTree::INodePtr& remoteAddressOverride = nullptr) const;

    REGISTER_YSON_STRUCT(TPluginTypeConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPluginTypeConfig)

////////////////////////////////////////////////////////////////////////////////

struct TDynamicPluginManagerConfig
    : public NYTree::TYsonStruct
{
    static constexpr auto DefaultProfilingPeriod = TDuration::Seconds(1);

    bool AllowCreatePlugins;

    THashMap<std::string, TPluginTypeConfigPtr> RegisteredPluginTypes;

    TDuration ProfilingPeriod;
    TDuration EventDeliveryPeriod;
    TDuration EventDeliveryTimeout;
    int MaxEventErrorCount;
    bool EnableEventDelivery;

    REGISTER_YSON_STRUCT(TDynamicPluginManagerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicPluginManagerConfig)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPluginServer
