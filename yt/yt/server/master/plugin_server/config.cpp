#include "config.h"

#include <yt/yt/core/rpc/config.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/node.h>

namespace NYT::NPluginServer {

using namespace NRpc;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

TBalancingChannelConfigPtr TPluginTypeConfig::GetChannelConfig(const INodePtr& remoteAddressOverride) const
{
    const auto& remoteAddress = remoteAddressOverride ? remoteAddressOverride : RemoteAddress;
    auto config = New<TBalancingChannelConfig>();
    switch (remoteAddress->GetType()) {
        case ENodeType::String: {
            auto address = ConvertTo<std::string>(remoteAddress);
            if (address.empty()) {
                THROW_ERROR_EXCEPTION("Plugin remote address must not be empty");
            }
            config->Addresses = std::vector<std::string>{std::move(address)};
            break;
        }

        case ENodeType::Map:
            config->Endpoints = ConvertTo<TServiceDiscoveryEndpointsConfigPtr>(remoteAddress);
            if (config->Endpoints->EndpointSetId.empty()) {
                THROW_ERROR_EXCEPTION("Plugin endpoint set id must not be empty");
            }
            for (const auto& cluster : config->Endpoints->Clusters) {
                if (cluster.empty()) {
                    THROW_ERROR_EXCEPTION("Plugin endpoint set cluster must not be empty");
                }
            }
            break;

        default:
            THROW_ERROR_EXCEPTION("Plugin remote_address must be an address string or an endpoint set configuration");
    }
    config->Postprocess();
    return config;
}

void TPluginTypeConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("remote_address", &TThis::RemoteAddress);
    registrar.Parameter("supports_copy", &TThis::SupportsCopy)
        .Default(true);
    registrar.Parameter("supports_move", &TThis::SupportsMove)
        .Default(true);

    registrar.Postprocessor([] (TThis* config) {
        config->GetChannelConfig();
    });
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicPluginManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("allow_create_plugins", &TThis::AllowCreatePlugins)
        .Default(false);

    registrar.Parameter("registered_plugin_types", &TThis::RegisteredPluginTypes)
        .Default();

    registrar.Parameter("profiling_period", &TThis::ProfilingPeriod)
        .Default(DefaultProfilingPeriod)
        .GreaterThan(TDuration::Zero());

    registrar.Parameter("event_delivery_period", &TThis::EventDeliveryPeriod)
        .Default(TDuration::MilliSeconds(100))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("event_delivery_timeout", &TThis::EventDeliveryTimeout)
        .Default(TDuration::Seconds(10))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("max_event_error_count", &TThis::MaxEventErrorCount)
        .Default(10)
        .GreaterThanOrEqual(0);
    registrar.Parameter("enable_event_delivery", &TThis::EnableEventDelivery)
        .Default(true);

    registrar.Postprocessor([] (TThis* config) {
        for (const auto& [pluginType, pluginConfig] : config->RegisteredPluginTypes) {
            if (pluginType.empty() || !pluginConfig) {
                THROW_ERROR_EXCEPTION("Registered plugin types must have non-empty names and non-null configurations");
            }
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NPluginServer
