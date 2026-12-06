#pragma once

#include "public.h"

#include <yt/yt/core/ytree/yson_struct.h>

#include <yt/yt/flow/library/cpp/agent/public.h>

#include <yt/yt/library/cypress_election/public.h>

#include <yt/yt/client/api/rpc_proxy/public.h>

namespace NYT::NFlow::NAgentServer {

////////////////////////////////////////////////////////////////////////////////

//! Cluster that hosts the agent state of all target clusters.
struct TFlowAgentStateConfig
    : public NYTree::TYsonStruct
{
    NApi::NRpcProxy::TConnectionConfigPtr RpcProxy;
    NYPath::TYPath Root;

    REGISTER_YSON_STRUCT(TFlowAgentStateConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TFlowAgentStateConfig)

////////////////////////////////////////////////////////////////////////////////

struct TFlowAgentClusterConfig
    : public NYTree::TYsonStruct
{
    //! Defaults to a connection to the cluster URL equal to the cluster name.
    NApi::NRpcProxy::TConnectionConfigPtr RpcProxy;
    NAgent::TFlowAgentConfigPtr Agent;
    NCypressElection::TCypressElectionManagerConfigPtr ElectionManager;

    REGISTER_YSON_STRUCT(TFlowAgentClusterConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TFlowAgentClusterConfig)

////////////////////////////////////////////////////////////////////////////////

struct TFlowAgentBootstrapConfig
    : public virtual NYTree::TYsonStruct
{
    int MonitoringPort{};
    bool ExposeConfigInOrchid{};
    TFlowAgentStateConfigPtr State;
    THashMap<std::string, TFlowAgentClusterConfigPtr> Clusters;
    TDuration ClusterInitializationRetryPeriod;

    REGISTER_YSON_STRUCT(TFlowAgentBootstrapConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TFlowAgentBootstrapConfig)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NAgentServer
