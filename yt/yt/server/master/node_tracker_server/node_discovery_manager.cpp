#include "node_tracker.h"
#include "private.h"
#include "config.h"
#include "node.h"
#include "rack.h"
#include "node_discovery_manager.h"

#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/public.h>
#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/server/master/object_server/object_manager.h>

#include <yt/yt/ytlib/cypress_client/public.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

namespace NYT::NNodeTrackerServer {

using NYT::ToProto;

using namespace NConcurrency;
using namespace NCypressClient;
using namespace NCellMaster;
using namespace NNodeTrackerClient;

////////////////////////////////////////////////////////////////////////////////

void TNodeListForRole::UpdateAddresses()
{
    Addresses_.clear();
    for (auto node : Nodes_) {
        Addresses_.push_back(node->GetDefaultAddress());
    }
}

void TNodeListForRole::Clear()
{
    Nodes_.clear();
    Addresses_.clear();
}

void TNodeListForRole::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, Nodes_);
}

PHOENIX_DEFINE_TYPE(TNodeListForRole);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TNodeListForRole);

////////////////////////////////////////////////////////////////////////////////

TNodeDiscoveryManagerConfigPtr GetConfigByNodeRole(
    const TDynamicNodeTrackerConfigPtr& config,
    ENodeRole nodeRole)
{
    switch (nodeRole) {
        case ENodeRole::MasterCache:
            return config->MasterCacheManager;
        case ENodeRole::TimestampProvider:
            return config->TimestampProviderManager;
        default:
            YT_ABORT();
    }
}

////////////////////////////////////////////////////////////////////////////////

TNodeDiscoveryManager::TNodeDiscoveryManager(
    NCellMaster::TBootstrap* bootstrap,
    ENodeRole nodeRole)
    : Bootstrap_(bootstrap)
    , NodeRole_(nodeRole)
    , Logger(NodeTrackerServerLogger().WithTag("NodeRole", NodeRole_))
{
    Bootstrap_->GetConfigManager()->SubscribeConfigChanged(
        BIND(&TNodeDiscoveryManager::OnDynamicConfigChanged, MakeWeak(this)));
    Bootstrap_->GetHydraFacade()->GetHydraManager()->SubscribeLeaderActive(
        BIND(&TNodeDiscoveryManager::OnLeaderActive, MakeWeak(this)));
    Bootstrap_->GetHydraFacade()->GetHydraManager()->SubscribeStopLeading(
        BIND(&TNodeDiscoveryManager::OnStopLeading, MakeWeak(this)));
}

void TNodeDiscoveryManager::OnDynamicConfigChanged(TDynamicClusterConfigPtr /*oldConfig*/)
{
    Config_ = GetConfigByNodeRole(Bootstrap_->GetConfigManager()->GetConfig()->NodeTracker, NodeRole_);

    if (PeriodicExecutor_) {
        PeriodicExecutor_->SetPeriod(Config_->UpdatePeriod);
    }
}

void TNodeDiscoveryManager::OnLeaderActive()
{
    PeriodicExecutor_ = New<TPeriodicExecutor>(
        Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(EAutomatonThreadQueue::Periodic),
        BIND(&TNodeDiscoveryManager::UpdateNodeList, MakeWeak(this)));
    PeriodicExecutor_->Start();
}

void TNodeDiscoveryManager::OnStopLeading()
{
    if (PeriodicExecutor_) {
        YT_UNUSED_FUTURE(PeriodicExecutor_->Stop());
        PeriodicExecutor_.Reset();
    }
}

bool TNodeDiscoveryManager::IsGoodNode(const TNode* node) const
{
    return node->GetAggregatedState() == ENodeState::Online &&
        IsObjectAlive(node) &&
        Config_->NodeTagFilter.IsSatisfiedBy(node->Tags());
}

void TNodeDiscoveryManager::UpdateNodeList()
{
    auto nodes = Bootstrap_->GetNodeTracker()->GetNodesForRole(NodeRole_);

    YT_TLOG_INFO("Started updating nodes")
        .With("OldNodes", MakeFormattableView(nodes, TNodePtrAddressFormatter()));

    THashSet<TNode*> selectedNodeSet(nodes.begin(), nodes.end());
    THashMap<TRack*, int> nodeCountPerRack;

    auto isRackLimitSatisfied = [&] (TNode* node, int rackLimit) {
        if (!IsGoodNode(node)) {
            return false;
        }

        auto* rack = node->GetRack();
        return !rack || nodeCountPerRack[rack] < rackLimit;
    };

    for (auto node : nodes) {
        if (isRackLimitSatisfied(node, Config_->MaxPeersPerRack)) {
            ++nodeCountPerRack[node->GetRack()];
        } else {
            selectedNodeSet.erase(node);
        }
    }

    while (std::ssize(selectedNodeSet) > Config_->PeerCount) {
        auto it = selectedNodeSet.begin();
        --nodeCountPerRack[(*it)->GetRack()];
        selectedNodeSet.erase(it);
    }

    int nodesToReplaceCount = Config_->PeerCount - std::ssize(selectedNodeSet);
    if (nodesToReplaceCount == 0) {
        YT_TLOG_INFO("No new nodes needed");
    } else {
        YT_TLOG_INFO("New nodes needed")
            .With("NodesToReplaceCount", nodesToReplaceCount);
    }

    auto updateSelectedNodeSet = [&] (int maxPeersPerRack) {
        for (auto [_, node] : Bootstrap_->GetNodeTracker()->Nodes()) {
            if (!IsObjectAlive(node)) {
                continue;
            }

            if (nodesToReplaceCount == 0) {
                break;
            }

            if (!selectedNodeSet.contains(node) && isRackLimitSatisfied(node, maxPeersPerRack)) {
                ++nodeCountPerRack[node->GetRack()];
                YT_VERIFY(selectedNodeSet.insert(node).second);
                --nodesToReplaceCount;
            }
        }
    };

    updateSelectedNodeSet(Config_->MaxPeersPerRack);

    int rackCount = std::ssize(nodeCountPerRack);
    if (nodesToReplaceCount > 0 && rackCount > 0) {
        YT_TLOG_WARNING("There is not enough alive nodes satisfying rack awareness")
            .With("MaxPeersPerRack", Config_->MaxPeersPerRack)
            .With("NewNodesCount", selectedNodeSet.size())
            .With("NeededNodesCount", nodesToReplaceCount);
        auto nodeCount = (nodesToReplaceCount + rackCount - 1) / rackCount;
        updateSelectedNodeSet(nodeCount);
        updateSelectedNodeSet(Config_->PeerCount);
    }

    if (std::ssize(selectedNodeSet) < Config_->PeerCount) {
        YT_TLOG_WARNING("Failed to find enough alive nodes satisfying node tag filter")
            .With("Filter", Config_->NodeTagFilter.GetFormula());
    }
    YT_TLOG_INFO("Node list updated")
        .With("NewNodeList", MakeFormattableView(selectedNodeSet, TNodePtrAddressFormatter()));

    CommitNewNodes(selectedNodeSet);
}

void TNodeDiscoveryManager::CommitNewNodes(const THashSet<TNode*>& nodes)
{
    NProto::TReqUpdateNodesForRole request;
    request.set_node_role(ToProto(NodeRole_));
    for (auto* node : nodes) {
        request.add_node_ids(ToProto(node->GetId()));
    }

    YT_UNUSED_FUTURE(CreateMutation(Bootstrap_->GetHydraFacade()->GetHydraManager(), request)
        ->CommitAndLog(Logger));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NNodeTrackerServer
