#include <yt/yt/flow/library/cpp/agent/config.h>

#include <yt/yt/flow/library/cpp/agent_server/config.h>

#include <yt/yt/library/cypress_election/config.h>

#include <yt/yt/client/api/rpc_proxy/config.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/convert.h>

namespace NYT::NFlow::NAgentServer {
namespace {

using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

TFlowAgentBootstrapConfigPtr ParseConfig(TStringBuf yson)
{
    return ConvertTo<TFlowAgentBootstrapConfigPtr>(TYsonString(yson));
}

TEST(TFlowAgentConfigTest, DerivesClusterConfigurationFromClusterName)
{
    auto config = ParseConfig(
        "{"
        "state={rpc_proxy={cluster_url=pythia;};root=\"//home/flow-agent\";};"
        "clusters={"
        "hahn={};"
        "arnold={rpc_proxy={cluster_url=\"arnold.example\";};};"
        "};"
        "}");
    EXPECT_EQ(config->Clusters.at("hahn")->RpcProxy->ClusterUrl, "hahn");
    EXPECT_EQ(config->Clusters.at("arnold")->RpcProxy->ClusterUrl, "arnold.example");
    for (const auto& clusterName : {"hahn", "arnold"}) {
        const auto& cluster = config->Clusters.at(clusterName);
        EXPECT_EQ(cluster->Agent->PipelinesTablePath, "//home/flow-agent/pipelines");
        EXPECT_EQ(cluster->Agent->Cluster, clusterName);
        EXPECT_EQ(cluster->ElectionManager->LockPath, Format("//home/flow-agent/agent_leader_locks/%v", clusterName));
    }
}

TEST(TFlowAgentConfigTest, RejectsIncompleteStateConfiguration)
{
    // Missing state.
    EXPECT_THROW(ParseConfig("{clusters={hahn={rpc_proxy={cluster_url=hahn;};};};}"), std::exception);
    // Missing clusters.
    EXPECT_THROW(
        ParseConfig("{state={rpc_proxy={cluster_url=pythia;};root=\"//home/flow-agent\";};}"),
        std::exception);
    // An explicit lock path.
    EXPECT_THROW(
        ParseConfig(
            "{"
            "state={rpc_proxy={cluster_url=pythia;};root=\"//home/flow-agent\";};"
            "clusters={hahn={rpc_proxy={cluster_url=hahn;};election_manager={lock_path=\"//custom/lock\";};};};"
            "}"),
        std::exception);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NAgentServer
