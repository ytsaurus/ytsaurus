#include "config.h"

#include <yt/yt/flow/library/cpp/agent/config.h>

#include <yt/yt/library/cypress_election/config.h>

#include <yt/yt/client/api/rpc_proxy/config.h>

#include <yt/yt/core/ypath/token.h>

namespace NYT::NFlow::NAgentServer {

////////////////////////////////////////////////////////////////////////////////

namespace {

void ResolveClusterConfig(
    const TFlowAgentClusterConfigPtr& clusterConfig,
    const TFlowAgentStateConfigPtr& stateConfig,
    const std::string& clusterName)
{
    THROW_ERROR_EXCEPTION_UNLESS(
        clusterConfig->ElectionManager->LockPath.empty(),
        "Flow agent election lock path of cluster %Qv is derived from the state root and must not be set",
        clusterName);

    if (!clusterConfig->RpcProxy) {
        clusterConfig->RpcProxy = NApi::NRpcProxy::TConnectionConfig::CreateFromClusterUrl(clusterName);
    }
    clusterConfig->Agent->Cluster = clusterName;
    clusterConfig->Agent->PipelinesTablePath = stateConfig->Root + "/pipelines";
    // Leaders are elected per cluster, so the lock is not shared like the table.
    clusterConfig->ElectionManager->LockPath = Format("%v/agent_leader_locks/%v",
        stateConfig->Root,
        NYPath::ToYPathLiteral(clusterName));
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void TFlowAgentStateConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("rpc_proxy", &TThis::RpcProxy);
    registrar.Parameter("root", &TThis::Root)
        .NonEmpty();
}

////////////////////////////////////////////////////////////////////////////////

void TFlowAgentClusterConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("rpc_proxy", &TThis::RpcProxy)
        .Optional();
    registrar.Parameter("agent", &TThis::Agent)
        .DefaultNew();
    registrar.Parameter("election_manager", &TThis::ElectionManager)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

void TFlowAgentBootstrapConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("monitoring_port", &TThis::MonitoringPort)
        .Default(0)
        .GreaterThanOrEqual(0)
        .LessThan(65536);
    registrar.Parameter("expose_config_in_orchid", &TThis::ExposeConfigInOrchid)
        .Default(true);
    registrar.Parameter("state", &TThis::State);
    registrar.Parameter("clusters", &TThis::Clusters)
        .NonEmpty();
    registrar.Parameter("cluster_initialization_retry_period", &TThis::ClusterInitializationRetryPeriod)
        .Default(TDuration::Seconds(5))
        .GreaterThan(TDuration::Zero());

    registrar.Postprocessor([] (TThis* config) {
        for (const auto& [clusterName, clusterConfig] : config->Clusters) {
            THROW_ERROR_EXCEPTION_UNLESS(!clusterName.empty(), "Flow agent cluster name must not be empty");
            THROW_ERROR_EXCEPTION_UNLESS(
                clusterConfig,
                "Missing configuration for Flow agent cluster %Qv",
                clusterName);

            ResolveClusterConfig(clusterConfig, config->State, clusterName);
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NAgentServer
