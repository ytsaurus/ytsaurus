#include "chunk_placement.h"

#include "chunk.h"
#include "chunk_location.h"
#include "chunk_manager.h"
#include "config.h"
#include "consistent_chunk_placement.h"
#include "private.h"

#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/hydra_facade.h>
#include <yt/yt/server/master/cell_master/world_initializer.h>

#include <yt/yt/server/master/node_tracker_server/data_center.h>
#include <yt/yt/server/master/node_tracker_server/host.h>
#include <yt/yt/server/master/node_tracker_server/node.h>
#include <yt/yt/server/master/node_tracker_server/node_tracker.h>
#include <yt/yt/server/master/node_tracker_server/rack.h>

#include <yt/yt/server/master/object_server/object.h>

#include <util/random/random.h>

#include <array>
#include <ranges>

namespace NYT::NChunkServer {

using namespace NObjectClient;
using namespace NObjectServer;
using namespace NChunkClient;
using namespace NNodeTrackerServer;
using namespace NCellMaster;
using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

void TChunkPlacement::TWeightedRandomNodeChooser::InsertNodeOrCrash(TNodeId nodeId, double unscaledWeight, double loadFactor)
{
    // NB: IO unscaledWeight are in [0, 1], but the zero weights were skipped earlier, check #IsValidWriteTargetToInsert.
    YT_VERIFY(unscaledWeight > 0);

    // Keep every eligible node selectable when scaling would truncate its weight to zero.
    auto scaledWeight = Max<i64>(1, static_cast<i64>(unscaledWeight * WeightMultiplier_));
    // Overflow is not expected, but it's paranoia.
    YT_VERIFY(scaledWeight <= Max<i64>() - TotalSumOfWeights_);

    auto lastPosition = NodeDescriptors_.size();
    NodeDescriptors_.emplace_back(nodeId, scaledWeight, loadFactor);
    WeightedNodes_.EmplaceBack(scaledWeight);
    TotalSumOfWeights_ += scaledWeight;
    EmplaceOrCrash(NodeToIndex_, nodeId, lastPosition);
}

void TChunkPlacement::TWeightedRandomNodeChooser::RemoveNode(TNodeId nodeId)
{
    auto nodeIt = GetIteratorOrCrash(NodeToIndex_, nodeId);
    auto nodeIndex = nodeIt->second;
    auto lastNodeIndex = NodeDescriptors_.size() - 1;

    auto nodeToRemoveIt = NodeDescriptors_.begin() + nodeIndex;
    auto nodeToRemoveWeight = nodeToRemoveIt->Weight;
    auto lastNodeIt = NodeDescriptors_.begin() + lastNodeIndex;

    WeightedNodes_.PopBack();
    WeightedNodes_.Increment(nodeIndex, NodeDescriptors_[lastNodeIndex].Weight - NodeDescriptors_[nodeIndex].Weight);
    NodeToIndex_[lastNodeIt->NodeId] = nodeIndex;
    std::iter_swap(nodeToRemoveIt, lastNodeIt);

    TotalSumOfWeights_ -= nodeToRemoveWeight;
    NodeToIndex_.erase(nodeIt);
    NodeDescriptors_.pop_back();
}

bool TChunkPlacement::TWeightedRandomNodeChooser::Contains(TNodeId nodeId) const
{
    return NodeToIndex_.find(nodeId) != NodeToIndex_.end();
}

bool TChunkPlacement::TWeightedRandomNodeChooser::Empty() const
{
    YT_VERIFY(NodeToIndex_.size() == NodeDescriptors_.size());
    return NodeDescriptors_.empty();
}

i64 TChunkPlacement::TWeightedRandomNodeChooser::Size() const
{
    YT_VERIFY(NodeToIndex_.size() == NodeDescriptors_.size());
    return NodeDescriptors_.size();
}

TNodeId TChunkPlacement::TWeightedRandomNodeChooser::GetNode(i64 weight) const
{
    auto index = WeightedNodes_.UpperBound(weight);
    return NodeDescriptors_[index - 1].NodeId;
}

i64 TChunkPlacement::TWeightedRandomNodeChooser::GetLeftBound(TNodeId nodeId) const
{
    auto index = GetOrCrash(NodeToIndex_, nodeId);
    return WeightedNodes_.GetCumulativeSum(index);
}

i64 TChunkPlacement::TWeightedRandomNodeChooser::GetWeight(TNodeId nodeId) const
{
    auto index = GetIteratorOrCrash(NodeToIndex_, nodeId)->second;
    return NodeDescriptors_[index].Weight;
}

double TChunkPlacement::TWeightedRandomNodeChooser::GetLoadFactor(TNodeId nodeId) const
{
    auto index = GetIteratorOrCrash(NodeToIndex_, nodeId)->second;
    return NodeDescriptors_[index].LoadFactor;
}

TChunkPlacement::TAllocationSession TChunkPlacement::TWeightedRandomNodeChooser::StartAllocationSession(int nodesToCheckBeforeGivingUpOnWriteTargetAllocation)
{
    return TAllocationSession(
        this,
        TotalSumOfWeights_,
        std::min<int>(nodesToCheckBeforeGivingUpOnWriteTargetAllocation, NodeDescriptors_.size()));
}

////////////////////////////////////////////////////////////////////////////////

TChunkPlacement::TAllocationSession::TAllocationSession(
    TWeightedRandomNodeChooser* weightedRandomNodeChooser,
    i64 totalSumOfWeights,
    int nodesToCheckBeforeGivingUpOnWriteTargetAllocation)
    : WeightedRandomNodeChooser_(weightedRandomNodeChooser)
    , RemainingSumOfWeights_(totalSumOfWeights)
    , NodesToCheckBeforeFailing_(nodesToCheckBeforeGivingUpOnWriteTargetAllocation)
{ }

bool TChunkPlacement::TAllocationSession::HasFailed() const
{
    return NodesChecked_ >= NodesToCheckBeforeFailing_;
}

TNodeId TChunkPlacement::TAllocationSession::PickOneNode()
{
    auto currentWeight = static_cast<i64>(RandomNumber<ui64>(RemainingSumOfWeights_));
    for (auto removedNodeIt = RemovedNodes_.begin(); removedNodeIt != RemovedNodes_.end(); ++removedNodeIt) {
        if (removedNodeIt->LeftBound <= currentWeight) {
            currentWeight += removedNodeIt->Weight;
        }
    }
    auto node = WeightedRandomNodeChooser_->GetNode(currentWeight);
    return node;
}

TNodeId TChunkPlacement::TAllocationSession::PickRandomNode()
{
    YT_ASSERT(!HasFailed());
    auto firstPickedNodeId = PickOneNode();
    auto secondPickedNodeId = PickOneNode();

    auto resultingPickNodeId = WeightedRandomNodeChooser_->GetLoadFactor(firstPickedNodeId) < WeightedRandomNodeChooser_->GetLoadFactor(secondPickedNodeId)
        ? firstPickedNodeId
        : secondPickedNodeId;

    auto resultingPickNodeDescription = TRemovedNodeDescriptor(
        resultingPickNodeId,
        WeightedRandomNodeChooser_->GetLeftBound(resultingPickNodeId),
        WeightedRandomNodeChooser_->GetWeight(resultingPickNodeId));
    auto isInserted = false;
    for (auto removedNodeIt = RemovedNodes_.begin(); removedNodeIt != RemovedNodes_.end(); ++removedNodeIt) {
        YT_TLOG_ALERT_IF(resultingPickNodeDescription == *removedNodeIt, "Picked a node that was already chosen previously")
            .With("NodeId", resultingPickNodeId);

        if (resultingPickNodeDescription.LeftBound < removedNodeIt->LeftBound) {
            RemovedNodes_.insert(removedNodeIt, resultingPickNodeDescription);
            isInserted = true;
            break;
        }
    }
    if (!isInserted) {
        RemovedNodes_.push_back(resultingPickNodeDescription);
    }
    RemainingSumOfWeights_ -= resultingPickNodeDescription.Weight;
    NodesChecked_++;
    return resultingPickNodeId;
}

////////////////////////////////////////////////////////////////////////////////

TChunkPlacement::TChunkPlacement(
    TBootstrap* bootstrap,
    TConsistentChunkPlacementPtr consistentPlacement)
    : Bootstrap_(bootstrap)
    , Config_(bootstrap->GetConfig()->ChunkManager)
    , ConsistentPlacement_(std::move(consistentPlacement))
{
    const auto& configManager = Bootstrap_->GetConfigManager();
    configManager->SubscribeConfigChanged(BIND_NO_PROPAGATE(&TChunkPlacement::OnDynamicConfigChanged, MakeWeak(this)));
}

void TChunkPlacement::Clear()
{
    MediumToNodeChooser_.clear();
    EnableTwoRandomChoicesWriteTargetAllocation_ = false;
    NodesToCheckBeforeGivingUpOnWriteTargetAllocation_ = 0;

    MediumToLoadFactorToNode_.clear();
    IsDataCenterAware_ = false;
    IsDataCenterFailureDetectorEnabled_ = false;
    IsNodeWriteSessionLimitEnabled_ = false;
    IsNodeWriteSessionLimitForUserAllocationEnabled_ = false;
    StorageDataCenters_.clear();
    BannedStorageDataCenters_.clear();
    TemporarilyUnavailableStorageDataCenters_.clear();
    FaultyStorageDataCenters_.clear();
    PerMediumAliveStorageDataCenters_.clear();
    DataCenterSetErrors_.clear();
    DataCenterFaultErrors_.clear();
}

void TChunkPlacement::Initialize()
{
    RecomputeDataCenterSets();

    const auto& nodes = Bootstrap_->GetNodeTracker()->Nodes();
    for (auto [nodeId, node] : nodes) {
        if (!IsObjectAlive(node)) {
            continue;
        }

        OnNodeUpdated(node);
    }
}

void TChunkPlacement::OnDynamicConfigChanged(TDynamicClusterConfigPtr oldConfig)
{
    IsDataCenterAware_ = GetDynamicConfig()->UseDataCenterAwareReplicator;
    IsDataCenterFailureDetectorEnabled_ = GetDynamicConfig()->DataCenterFailureDetector->Enable;
    EnableTwoRandomChoicesWriteTargetAllocation_ = GetDynamicConfig()->EnableTwoRandomChoicesWriteTargetAllocation;
    NodesToCheckBeforeGivingUpOnWriteTargetAllocation_ = GetDynamicConfig()->NodesToCheckBeforeGivingUpOnWriteTargetAllocation;
    IsNodeWriteSessionLimitEnabled_ = GetDynamicConfig()->EnableNodeWriteSessionLimitOnWriteTargetAllocation;
    IsNodeWriteSessionLimitForUserAllocationEnabled_ = GetDynamicConfig()->EnableNodeWriteSessionLimitForUserOnWriteTargetAllocation;
    UseHostAwareReplicator_ = GetDynamicConfig()->UseHostAwareReplicator;

    if (!IsDataCenterFailureDetectorEnabled_) {
        FaultyStorageDataCenters_.clear();
        DataCenterFaultErrors_.clear();
    }
    if (oldConfig->ChunkManager->UseDataCenterAwareReplicator != IsDataCenterAware_) {
        // Changing awareness also affects nodes without a configured data center.
        Initialize();
        Bootstrap_->GetChunkManager()->ScheduleGlobalChunkRefresh();
    } else {
        RecomputeDataCenterSets();
    }
}

void TChunkPlacement::OnNodeRegistered(TNode* node)
{
    RegisterNode(node);
}

void TChunkPlacement::RegisterNode(TNode* node)
{
    if (!node->ReportedDataNodeHeartbeat()) {
        return;
    }

    InsertToLoadFactorMaps(node);
}

void TChunkPlacement::OnNodeUpdated(TNode* node)
{
    UnregisterNode(node);
    RegisterNode(node);
}

void TChunkPlacement::OnNodeUnregistered(TNode* node)
{
    UnregisterNode(node);
}

void TChunkPlacement::UnregisterNode(TNode* node)
{
    node->ClearSessionHints();

    RemoveFromLoadFactorMaps(node);
}

void TChunkPlacement::OnNodeDisposed(TNode* node)
{
    for (const auto& item : node->LoadFactorIterators()) {
        YT_VERIFY(!item.second);
    }

    for (const auto& [_, nodeToLoadFactorMap] : MediumToNodeChooser_) {
        YT_VERIFY(!nodeToLoadFactorMap.Contains(node->GetId()));
    }
}

void TChunkPlacement::OnDataCenterChanged(TDataCenter* /*dataCenter*/)
{
    RecomputeDataCenterSets();
}

void TChunkPlacement::OnMediumCreated(TDomesticMedium* medium)
{
    if (!IsDataCenterAware_) {
        return;
    }

    // New media inherit the global data center configuration, so existing media are unaffected.
    // No node has an IOWeights entry for the new medium yet: RecomputeMediumStatistics skips unknown media.
    // Heartbeats reporting the new medium will populate IOWeights and call OnNodeUpdated,
    // adding placement targets even for empty locations. There is no need to revisit nodes here.
    auto aliveDataCenters = ComputeAliveStorageDataCenters(medium->GetIndex());
    if (!aliveDataCenters.empty()) {
        EmplaceOrCrash(PerMediumAliveStorageDataCenters_, medium->GetIndex(), std::move(aliveDataCenters));
    }
}

void TChunkPlacement::OnMediumChanged()
{
    RecomputeDataCenterSets();
}

bool TChunkPlacement::IsDataCenterFeasible(const TDataCenter* dataCenter, int mediumIndex) const
{
    auto it = PerMediumAliveStorageDataCenters_.find(mediumIndex);
    return it != PerMediumAliveStorageDataCenters_.end() && it->second.contains(dataCenter);
}

int TChunkPlacement::GetAliveStorageDataCenterCount(int mediumIndex) const
{
    auto it = PerMediumAliveStorageDataCenters_.find(mediumIndex);
    return it != PerMediumAliveStorageDataCenters_.end() ? std::ssize(it->second) : 0;
}

const THashSet<std::string>& TChunkPlacement::GetStorageDataCenterNames(int mediumIndex) const
{
    const auto* medium = Bootstrap_->GetChunkManager()->GetMediumByIndex(mediumIndex);
    if (medium->IsDomestic() && !medium->AsDomestic()->Config()->StorageDataCenters.empty()) {
        return medium->AsDomestic()->Config()->StorageDataCenters;
    }
    return GetDynamicConfig()->StorageDataCenters;
}

const THashSet<std::string>& TChunkPlacement::GetBannedStorageDataCenterNames(int mediumIndex) const
{
    const auto* medium = Bootstrap_->GetChunkManager()->GetMediumByIndex(mediumIndex);
    if (medium->IsDomestic() && !medium->AsDomestic()->Config()->BannedStorageDataCenters.empty()) {
        return medium->AsDomestic()->Config()->BannedStorageDataCenters;
    }
    return GetDynamicConfig()->BannedStorageDataCenters;
}

THashSet<std::string> TChunkPlacement::GetAllStorageDataCenterNames() const
{
    auto result = GetDynamicConfig()->StorageDataCenters;
    for (auto [_, medium] : Bootstrap_->GetChunkManager()->Media()) {
        if (IsObjectAlive(medium) && medium->IsDomestic()) {
            const auto& dataCenters = medium->AsDomestic()->Config()->StorageDataCenters;
            result.insert(dataCenters.begin(), dataCenters.end());
        }
    }
    return result;
}

bool TChunkPlacement::IsDataCenterTemporarilyUnavailable(const TDataCenter* dataCenter) const
{
    return TemporarilyUnavailableStorageDataCenters_.contains(dataCenter);
}

THashSet<std::string> TChunkPlacement::GetFaultyStorageDataCenterNames() const
{
    THashSet<std::string> result;
    for (const auto* faultyDataCenter : FaultyStorageDataCenters_) {
        result.insert(faultyDataCenter->GetName());
    }
    return result;
}

void TChunkPlacement::CheckFaultyDataCentersOnPrimaryMaster()
{
    // If replicator is not data center aware, data center sets are not required.
    if (!IsDataCenterAware_ || !IsDataCenterFailureDetectorEnabled_) {
        return;
    }

    DataCenterFaultErrors_.clear();
    auto oldFaultyStorageDataCenters = std::exchange(FaultyStorageDataCenters_, {});

    const auto& nodeTracker = Bootstrap_->GetNodeTracker();
    for (const auto& dataCenterName : GetAllStorageDataCenterNames()) {
        auto* dataCenter = nodeTracker->FindDataCenterByName(dataCenterName);
        if (!IsObjectAlive(dataCenter)) {
            auto error = TError("Storage data center %Qv not found",
                dataCenterName);
            DataCenterFaultErrors_.push_back(std::move(error));
            continue;
        }

        auto dataCenterIsEnabled = !oldFaultyStorageDataCenters.contains(dataCenter);
        auto shouldReportFault =
            !BannedStorageDataCenters_.contains(dataCenter) &&
            !TemporarilyUnavailableStorageDataCenters_.contains(dataCenter);

        auto dataCenterStatistics = nodeTracker->GetDataCenterFlavoredNodeStatistics(dataCenter, ENodeFlavor::Data);
        if (!dataCenterStatistics) {
            if (shouldReportFault) {
                auto error = TError("Storage data center %Qv doesn't have statistics",
                    dataCenterName);
                DataCenterFaultErrors_.push_back(std::move(error));
            }

            if (!dataCenterIsEnabled) {
                InsertOrCrash(FaultyStorageDataCenters_, dataCenter);
            }
            continue;
        }

        auto error = ComputeDataCenterFaultiness(dataCenter, *dataCenterStatistics, dataCenterIsEnabled);
        if (!error.IsOK()) {
            if (shouldReportFault) {
                DataCenterFaultErrors_.push_back(std::move(error));
            }
            InsertOrCrash(FaultyStorageDataCenters_, dataCenter);
        }
    }

    RecomputeDataCenterSets();
}

void TChunkPlacement::SetFaultyDataCentersOnSecondaryMaster(const THashSet<std::string>& faultyDataCenters)
{
    // If replicator is not data center aware, data center sets are not required.
    if (!IsDataCenterAware_ || !IsDataCenterFailureDetectorEnabled_) {
        return;
    }

    FaultyStorageDataCenters_.clear();
    DataCenterFaultErrors_.clear();

    const auto& nodeTracker = Bootstrap_->GetNodeTracker();
    for (const auto& faultyDataCenterName : faultyDataCenters) {
        auto* dataCenter = nodeTracker->FindDataCenterByName(faultyDataCenterName);
        if (IsObjectAlive(dataCenter)) {
            InsertOrCrash(FaultyStorageDataCenters_, dataCenter);
        } else {
            auto error = TError("Received faulty storage data center %Qv not found",
                dataCenter);
            DataCenterFaultErrors_.push_back(std::move(error));
        }
    }

    RecomputeDataCenterSets();
}

TNodeList TChunkPlacement::GetConsistentPlacementWriteTargets(const TChunk* chunk, int mediumIndex)
{
    YT_ASSERT(IsConsistentChunkPlacementEnabled());
    YT_VERIFY(chunk->HasConsistentReplicaPlacementHash());

    // TODO(danilalexeev): YT-29395. Make consistent placement respect data center feasibility.
    return ConsistentPlacement_->GetWriteTargets(chunk, mediumIndex);
}

void TChunkPlacement::InsertToLoadFactorMaps(TNode* node)
{
    RemoveFromLoadFactorMaps(node);

    const auto& chunkManager = Bootstrap_->GetChunkManager();
    const auto& multicellManager = Bootstrap_->GetMulticellManager();
    auto chunkHostMasterCellCount = multicellManager->GetRoleMasterCellCount(EMasterCellRole::ChunkHost);

    // Iterate through IOWeights because IsValidWriteTargetToInsert check if IOWeights contains medium.
    for (const auto& [mediumIndex, weight] : node->IOWeights()) {
        auto* medium = chunkManager->FindMediumByIndex(mediumIndex);
        if (medium->IsOffshore()) {
            continue;
        }
        auto* domesticMedium = medium->AsDomestic();

        if (!IsValidWriteTargetToInsert(domesticMedium, node)) {
            continue;
        }

        auto loadFactor = node->GetLoadFactor(mediumIndex, chunkHostMasterCellCount);
        if (!loadFactor) {
            continue;
        }

        auto it = MediumToLoadFactorToNode_[domesticMedium].emplace(*loadFactor, node);
        node->SetLoadFactorIterator(mediumIndex, it);

        MediumToNodeChooser_[domesticMedium].InsertNodeOrCrash(node->GetId(), weight, *loadFactor);
    }
}

void TChunkPlacement::RemoveFromLoadFactorMaps(TNode* node)
{
    for (const auto& [mediumIndex, factorMapIter] : node->LoadFactorIterators()) {
        auto* medium = Bootstrap_->GetChunkManager()->FindMediumByIndex(mediumIndex);

        if (!factorMapIter || !medium || medium->IsOffshore()) {
            continue;
        }

        auto mediumToFactorMapIter = MediumToLoadFactorToNode_.find(medium->AsDomestic());
        YT_VERIFY(mediumToFactorMapIter != MediumToLoadFactorToNode_.end());

        auto& factorMap = mediumToFactorMapIter->second;
        factorMap.erase(*factorMapIter);
        node->SetLoadFactorIterator(mediumIndex, std::nullopt);

        if (factorMap.empty()) {
            MediumToLoadFactorToNode_.erase(mediumToFactorMapIter);
        }
    }

    for (auto it = MediumToNodeChooser_.begin(); it != MediumToNodeChooser_.end(); ) {
        auto& nodeToLoadFactorMap = it->second;

        if (nodeToLoadFactorMap.Contains(node->GetId())) {
            nodeToLoadFactorMap.RemoveNode(node->GetId());
        }

        if (nodeToLoadFactorMap.Empty()) {
            MediumToNodeChooser_.erase(it++);
        } else {
            ++it;
        }
    }
}

TNode* TChunkPlacement::FindPreferredNode(
    const std::optional<std::string>& preferredHostName,
    TDomesticMedium* medium)
{
    if (!preferredHostName) {
        return nullptr;
    }

    const auto& nodeTracker = Bootstrap_->GetNodeTracker();

    auto* preferredHost = nodeTracker->FindHostByName(*preferredHostName);
    // COMPAT(gritukan)
    if (!preferredHost) {
        if (auto* preferredNode = nodeTracker->FindNodeByHostName(*preferredHostName)) {
            preferredHost = preferredNode->GetHost();
        }
    }

    if (!preferredHost) {
        return nullptr;
    }

    for (auto* node : preferredHost->GetNodesWithFlavor(ENodeFlavor::Data)) {
        if (IsValidPreferredWriteTargetToAllocate(node, medium)) {
            // NB: Assuming a single data node per host here.
            return node;
        }
    }

    return nullptr;
}

std::optional<TNodeList> TChunkPlacement::FindConsistentPlacementWriteTargets(
    TDomesticMedium* medium,
    TChunk* chunk,
    const TStoredChunkReplicaList& replicas,
    const TChunkReplicaIndexList& replicaIndexes,
    int desiredCount,
    int minCount,
    const TNodeList* forbiddenNodes,
    const TNodeList* allocatedNodes,
    TNode* preferredNode)
{
    YT_ASSERT(replicaIndexes.empty() || std::ssize(replicaIndexes) == minCount);
    YT_ASSERT(std::find(replicaIndexes.begin(), replicaIndexes.end(), NChunkClient::GenericChunkReplicaIndex) == replicaIndexes.end());
    YT_ASSERT(replicaIndexes.empty() || chunk->IsErasure());

    if (!chunk->HasConsistentReplicaPlacementHash()) {
        return std::nullopt;
    }

    if (!IsConsistentChunkPlacementEnabled()) {
        return std::nullopt;
    }

    auto mediumIndex = medium->GetIndex();
    auto result = GetConsistentPlacementWriteTargets(chunk, mediumIndex);

    if (result.empty()) {
        return std::nullopt; // No online nodes.
    }

    if (minCount > std::ssize(result) || desiredCount > std::ssize(result)) {
        const auto& nodeTracker = Bootstrap_->GetNodeTracker();
        const auto& dataNodeStatistics = nodeTracker->GetFlavoredNodeStatistics(NNodeTrackerClient::ENodeFlavor::Data);
        if (desiredCount > dataNodeStatistics.OnlineNodeCount) {
            YT_TLOG_WARNING("Requested to allocate too many consistently placed chunk replica targets")
                .With("ChunkId", chunk->GetId())
                .With("ReplicaIndexes", replicaIndexes)
                .With("MediumIndex", mediumIndex)
                .With("MinReplicaCount", minCount)
                .With("DesiredReplicaCount", desiredCount)
                .With("ConsistentPlacementReplicaCount", std::ssize(result))
                .With("OnlineDataNodeCount", dataNodeStatistics.OnlineNodeCount);
        }
        return std::nullopt;
    }

    // NB: replicaIndexes may be empty.
    if (std::find_if(
        replicaIndexes.begin(),
        replicaIndexes.end(),
        [&] (int replicaIndex) {
            return replicaIndex >= std::ssize(result);
        })!= replicaIndexes.end())
    {
        YT_TLOG_ALERT("Target nodes dictated by consistent chunk placement are fewer than the specified replica index")
            .With("ChunkId", chunk->GetId())
            .With("MediumIndex", mediumIndex)
            .With("ConsistentPlacementTargetNodeCount", std::ssize(result))
            .With("ReplicaIndexes", replicaIndexes);
        return std::nullopt;
    }

    if (!replicaIndexes.empty()) {
        TNodeList filteredResult;
        filteredResult.reserve(replicaIndexes.size());
        for (auto replicaIndex : replicaIndexes) {
            filteredResult.push_back(result[replicaIndex]);
        }
        result = std::move(filteredResult);
        YT_ASSERT(std::ssize(replicaIndexes) == std::ssize(result));
    }

    YT_ASSERT(std::all_of(
        result.begin(),
        result.end(),
        [&] (TNode* node) {
            return node->IsValidWriteTarget();
        }));

    auto isNodeForbidden = [&] (TNode* node) {
        if (forbiddenNodes &&
            std::find(forbiddenNodes->begin(), forbiddenNodes->end(), node) != forbiddenNodes->end())
        {
            return true;
        }

        if (allocatedNodes &&
            std::find(allocatedNodes->begin(), allocatedNodes->end(), node) != allocatedNodes->end())
        {
            return true;
        }

        return false;
    };

    auto isNodeConsistent = [&] (TNode* node, int replicaIndex) {
        for (auto replica : replicas) {
            auto* locationReplica = replica.As<EStoredReplicaType::ChunkLocation>();
            if (!locationReplica) {
                continue;
            }
            if (replica.GetEffectiveMediumIndex() != mediumIndex) {
                continue;
            }

            auto* location = locationReplica->AsChunkLocationPtr();

            if (replicaIndex == NChunkClient::GenericChunkReplicaIndex) {
                if (location->GetNode() == node) {
                    return true;
                }
            } else if (replica.GetReplicaIndex() == replicaIndex) {
                return location->GetNode() == node;
            }
        }

        return false;
    };

    // Regular and erasure chunks are fundamentally different: for the former,
    // it's ok to reorder replicas and therefore we're allowed to filter out
    // some target nodes if necessary. For erasure chunks, a need to filter a
    // target node out means failing to place replicas consistently.

    // NB: The code below is quadratic, but all factors are small.
    if (chunk->IsErasure()) {
        for (auto* node : result) {
            if (isNodeForbidden(node)) {
                return std::nullopt;
            }

            if (replicaIndexes.empty()) {
                for (auto replicaIndex = 0; replicaIndex < std::ssize(result); ++replicaIndex) {
                    auto* node = result[replicaIndex];
                    if (isNodeConsistent(node, replicaIndex)) {
                        return std::nullopt;
                    }
                }
            } else {
                for (auto i = 0; i < std::ssize(result); ++i) {
                    auto* node = result[i];
                    auto replicaIndex = replicaIndexes[i];
                    if (isNodeConsistent(node, replicaIndex)) {
                        return std::nullopt;
                    }
                }
            }
        }
    } else {
        result.erase(
            std::remove_if(
                result.begin(),
                result.end(),
                [&] (TNode* node) {
                    return isNodeForbidden(node) || isNodeConsistent(node, NChunkClient::GenericChunkReplicaIndex);
                }),
            result.end());
    }

    if (std::ssize(result) < minCount) {
        return std::nullopt;
    }

    YT_VERIFY(!result.empty());

    YT_ASSERT(desiredCount >= std::ssize(replicaIndexes));
    if (desiredCount < std::ssize(result)) {
        // Make sure the preferred node makes it to the result after trimming.
        if (preferredNode && !chunk->IsErasure()) {
            auto it = std::find(result.begin(), result.end(), preferredNode);
            if (it != result.end()) {
                std::swap(result.front(), *it);
            }
        }
        // Trim the result.
        auto tailIt = result.begin();
        std::advance(tailIt, desiredCount);
        result.erase(tailIt, result.end());
    }

    return result;
}

TChunkLocation* TChunkPlacement::GetRemovalTarget(
    TChunkPtrWithReplicaAndMediumIndex chunkWithIndexes,
    const TStoredChunkReplicaList& replicas)
{
    auto* chunk = chunkWithIndexes.GetPtr();
    auto replicaIndex = chunkWithIndexes.GetReplicaIndex();
    auto mediumIndex = chunkWithIndexes.GetMediumIndex();
    auto maxReplicasPerRack = GetMaxReplicasPerRack(mediumIndex, chunk);

    std::array<i8, RackIndexBound> perRackCounters{};
    // TODO(gritukan): YT-16557.
    TCompactFlatMap<const TDataCenter*, i8, 4> perDataCenterCounters;

    for (auto replica : replicas) {
        auto* locationReplica = replica.As<EStoredReplicaType::ChunkLocation>();
        if (!locationReplica) {
            YT_TLOG_ALERT("Non-chunk location stored replica was found during processing removal targets for chunk, ignored")
                .With("ChunkId", chunk->GetId())
                .With("ReplicaMediumIndex", replica.GetEffectiveMediumIndex())
                .With("ReplicaIndex", replica.GetReplicaIndex());
            continue;
        }
        if (replica.GetEffectiveMediumIndex() != mediumIndex) {
            continue;
        }

        auto* location = locationReplica->AsChunkLocationPtr();

        if (const auto* rack = location->GetNode()->GetRack()) {
            ++perRackCounters[rack->GetIndex()];
            if (auto dataCenter = rack->GetDataCenter()) {
                ++perDataCenterCounters[dataCenter];
            }
        }
    }

    // An arbitrary node that violates consistent placement requirements.
    TChunkLocation* consistentPlacementWinner = nullptr;
    // An arbitrary node from a rack with too many replicas.
    TChunkLocation* rackWinner = nullptr;
    // An arbitrary node from a data center with too many replicas.
    TChunkLocation* dataCenterWinner = nullptr;
    // A node with the largest fill factor.
    TChunkLocation* fillFactorWinner = nullptr;

    TNodeList consistentPlacementNodes;
    if (chunk->HasConsistentReplicaPlacementHash() && IsConsistentChunkPlacementEnabled()) {
        // NB: Do not ask for consistent chunk placement on unexpected medium.
        const auto& chunkManager = Bootstrap_->GetChunkManager();
        auto* requisitionRegistry = chunkManager->GetChunkRequisitionRegistry();
        const auto& replication = chunk->GetAggregatedReplication(requisitionRegistry);
        for (const auto& entry : replication) {
            if (entry.GetMediumIndex() == mediumIndex) {
                consistentPlacementNodes = GetConsistentPlacementWriteTargets(chunk, mediumIndex);
                break;
            }
        }
    }

    auto isInconsistentlyPlaced = [&] (TNode* node) {
        if (!chunk->HasConsistentReplicaPlacementHash()) {
            return false;
        }

        if (!IsConsistentChunkPlacementEnabled()) {
            return false;
        }

        if (consistentPlacementNodes.empty()) {
            return false; // No online nodes.
        }

        return replicaIndex == GenericChunkReplicaIndex
            ? std::find(consistentPlacementNodes.begin(), consistentPlacementNodes.end(), node) == consistentPlacementNodes.end()
            : consistentPlacementNodes[replicaIndex] != node;
    };

    for (auto replica : replicas) {
        auto* locationReplica = replica.As<EStoredReplicaType::ChunkLocation>();
        if (!locationReplica) {
            // NB: Alerted above.
            continue;
        }
        if (chunk->IsJournal() && replica.GetReplicaState() != EChunkReplicaState::Sealed) {
            continue;
        }

        if (replica.GetEffectiveMediumIndex() != mediumIndex) {
            continue;
        }

        if (replica.GetReplicaIndex() != replicaIndex) {
            continue;
        }

        auto* location = locationReplica->AsChunkLocationPtr();
        auto node = location->GetNode();
        if (!IsValidRemovalTarget(node)) {
            continue;
        }

        if (isInconsistentlyPlaced(node)) {
            consistentPlacementWinner = location;
        }

        if (const auto* rack = node->GetRack()) {
            if (perRackCounters[rack->GetIndex()] > maxReplicasPerRack) {
                rackWinner = location;
            }

            if (auto dataCenter = rack->GetDataCenter()) {
                auto maxReplicasPerDataCenter = GetMaxReplicasPerDataCenter(
                    mediumIndex,
                    chunk,
                    dataCenter);
                if (perDataCenterCounters[dataCenter] > maxReplicasPerDataCenter) {
                    dataCenterWinner = location;
                }
            }
        }

        auto nodeFillFactor = node->GetFillFactor(mediumIndex);

        if (nodeFillFactor &&
            (!fillFactorWinner ||
                *nodeFillFactor > *fillFactorWinner->GetNode()->GetFillFactor(mediumIndex)))
        {
            fillFactorWinner = location;
        }
    }

    if (consistentPlacementWinner) {
        return consistentPlacementWinner;
    } else if (rackWinner) {
        return rackWinner;
    } else if (dataCenterWinner) {
        return dataCenterWinner;
    } else {
        return fillFactorWinner;
    }
}

bool TChunkPlacement::IsValidWriteTargetToInsert(TDomesticMedium* medium, TNode* node)
{
    if (!node->IsWriteEnabled(medium->GetIndex())) {
        // Do not write anything to nodes not accepting writes.
        return false;
    }

    return IsValidWriteTargetCore(node, medium);
}

bool TChunkPlacement::IsValidPreferredWriteTargetToAllocate(TNode* node, TDomesticMedium* medium)
{
    if (!node->IsWriteEnabled(medium->GetIndex())) {
        return false;
    }

    return IsValidWriteTargetCore(node, medium);
}

bool TChunkPlacement::IsValidWriteTargetCore(TNode* node, const TDomesticMedium* medium)
{
    if (!node->IsValidWriteTarget()) {
        return false;
    }

    // The above only checks DisableWriteSessions, not Effective*.
    if (node->GetEffectiveDisableWriteSessions()) {
        return false;
    }

    if (IsDataCenterAware_) {
        const auto* dataCenter = node->GetDataCenter();
        if (!dataCenter || !IsDataCenterFeasible(dataCenter, medium->GetIndex())) {
            return false;
        }
    }

    // Seems OK :)
    return true;
}

bool TChunkPlacement::IsValidRemovalTarget(TNode* node)
{
    if (!node->ReportedDataNodeHeartbeat()) {
        // Do not remove anything from a node before its first heartbeat or after it is unregistered.
        return false;
    }

    return true;
}

void TChunkPlacement::AddSessionHint(TNode* node, int mediumIndex, ESessionType sessionType)
{
    node->AddSessionHint(mediumIndex, sessionType);

    // NB: Insert removes node if it's present.
    InsertToLoadFactorMaps(node);
}

const std::vector<TError>& TChunkPlacement::GetAlerts() const
{
    return DataCenterSetErrors_;
}

const TDynamicChunkManagerConfigPtr& TChunkPlacement::GetDynamicConfig() const
{
    const auto& configManager = Bootstrap_->GetConfigManager();
    return configManager->GetConfig()->ChunkManager;
}

bool TChunkPlacement::IsConsistentChunkPlacementEnabled() const
{
    return GetDynamicConfig()->ConsistentReplicaPlacement->Enable;
}

THashSet<const TDataCenter*> TChunkPlacement::ComputeAliveStorageDataCenters(int mediumIndex) const
{
    const auto& nodeTracker = Bootstrap_->GetNodeTracker();
    const auto& storageDataCenterNames = GetStorageDataCenterNames(mediumIndex);
    const auto& bannedDataCenterNames = GetBannedStorageDataCenterNames(mediumIndex);

    auto isStorageDataCenterAlive = [&] (const TDataCenter* dataCenter) {
        auto isBanned = BannedStorageDataCenters_.contains(dataCenter);
        auto isBannedForMedium = bannedDataCenterNames.contains(dataCenter->GetName());
        auto isTemporarilyUnavailable = TemporarilyUnavailableStorageDataCenters_.contains(dataCenter);
        auto isFaulty = FaultyStorageDataCenters_.contains(dataCenter);
        return !isBanned && !isBannedForMedium && !isTemporarilyUnavailable && !isFaulty;
    };

    THashSet<const TDataCenter*> aliveDataCenters;
    for (const auto& dataCenterName : storageDataCenterNames) {
        auto* dataCenter = nodeTracker->FindDataCenterByName(dataCenterName);
        if (!IsObjectAlive(dataCenter)) {
            continue;
        }

        if (isStorageDataCenterAlive(dataCenter)) {
            InsertOrCrash(aliveDataCenters, dataCenter);
        }
    }

    return aliveDataCenters;
}

void TChunkPlacement::RecomputeDataCenterSets()
{
    // At first, clear everything.
    auto oldStorageDataCenters = std::exchange(StorageDataCenters_, {});
    auto oldBannedStorageDataCenters = std::exchange(BannedStorageDataCenters_, {});
    auto oldTemporarilyUnavailableStorageDataCenters = std::exchange(TemporarilyUnavailableStorageDataCenters_, {});
    auto oldPerMediumAliveStorageDataCenters = std::exchange(PerMediumAliveStorageDataCenters_, {});
    DataCenterSetErrors_.clear();

    auto refreshGuard = Finally([&] () noexcept {
        if (StorageDataCenters_ != oldStorageDataCenters ||
            BannedStorageDataCenters_ != oldBannedStorageDataCenters ||
            TemporarilyUnavailableStorageDataCenters_ != oldTemporarilyUnavailableStorageDataCenters ||
            PerMediumAliveStorageDataCenters_ != oldPerMediumAliveStorageDataCenters)
        {
            const auto& chunkManager = Bootstrap_->GetChunkManager();
            chunkManager->ScheduleGlobalChunkRefresh();
        }
    });

    // If replicator is not data center aware, data center sets are not required.
    if (!IsDataCenterAware_) {
        return;
    }

    const auto& nodeTracker = Bootstrap_->GetNodeTracker();
    for (const auto& storageDataCenter : GetAllStorageDataCenterNames()) {
        if (auto* dataCenter = nodeTracker->FindDataCenterByName(storageDataCenter); IsObjectAlive(dataCenter)) {
            InsertOrCrash(StorageDataCenters_, dataCenter);
        } else {
            auto error = TError("Storage data center %Qv is unknown",
                storageDataCenter);
            DataCenterSetErrors_.push_back(error);
        }
    }

    auto populateUnavailableDataCenterSet = [&] (
        const THashSet<std::string>& configuredDataCenters,
        THashSet<const TDataCenter*>* dataCenters,
        TStringBuf dataCenterKind)
    {
        for (const auto& configuredDataCenter : configuredDataCenters) {
            auto* dataCenter = nodeTracker->FindDataCenterByName(configuredDataCenter);
            if (!IsObjectAlive(dataCenter)) {
                DataCenterSetErrors_.push_back(TError(
                    "%v data center %Qv is unknown",
                    dataCenterKind,
                    configuredDataCenter));
                continue;
            }

            if (!StorageDataCenters_.contains(dataCenter)) {
                DataCenterSetErrors_.push_back(TError(
                    "%v data center %Qv is not a storage data center",
                    dataCenterKind,
                    configuredDataCenter));
                continue;
            }

            InsertOrCrash(*dataCenters, dataCenter);
        }
    };

    populateUnavailableDataCenterSet(
        GetDynamicConfig()->BannedStorageDataCenters,
        &BannedStorageDataCenters_,
        /*dataCenterKind*/ "Banned");
    populateUnavailableDataCenterSet(
        GetDynamicConfig()->TemporarilyUnavailableStorageDataCenters,
        &TemporarilyUnavailableStorageDataCenters_,
        /*dataCenterKind*/ "Temporarily unavailable");

    for (const auto& error : DataCenterFaultErrors_) {
        DataCenterSetErrors_.push_back(error);
    }

    for (auto [_, medium] : Bootstrap_->GetChunkManager()->Media()) {
        if (!IsObjectAlive(medium) || !medium->IsDomestic()) {
            continue;
        }

        auto mediumIndex = medium->GetIndex();
        auto aliveDataCenters = ComputeAliveStorageDataCenters(mediumIndex);
        if (!aliveDataCenters.empty()) {
            PerMediumAliveStorageDataCenters_.emplace(mediumIndex, std::move(aliveDataCenters));
        }
    }

    THashSet<const TDataCenter*> livenessChangedDataCenters;
    for (const auto& [mediumIndex, newDataCenters] : PerMediumAliveStorageDataCenters_) {
        auto it = oldPerMediumAliveStorageDataCenters.find(mediumIndex);
        for (auto* dataCenter : newDataCenters) {
            if (it == oldPerMediumAliveStorageDataCenters.end() || !it->second.contains(dataCenter)) {
                livenessChangedDataCenters.insert(dataCenter);
            }
        }
    }
    for (const auto& [mediumIndex, oldDataCenters] : oldPerMediumAliveStorageDataCenters) {
        auto it = PerMediumAliveStorageDataCenters_.find(mediumIndex);
        for (auto* dataCenter : oldDataCenters) {
            if (it == PerMediumAliveStorageDataCenters_.end() || !it->second.contains(dataCenter)) {
                livenessChangedDataCenters.insert(dataCenter);
            }
        }
    }
    for (auto* dataCenter : livenessChangedDataCenters) {
        const auto& nodeTracker = Bootstrap_->GetNodeTracker();
        for (auto* rack : nodeTracker->GetDataCenterRacks(dataCenter)) {
            for (auto* node : nodeTracker->GetRackNodes(rack)) {
                OnNodeUpdated(node);
            }
        }
    }
}

TError TChunkPlacement::ComputeDataCenterFaultiness(
    const TDataCenter* dataCenter,
    const NNodeTrackerClient::TAggregatedNodeStatistics& dataCenterStatistics,
    bool dataCenterIsEnabled) const
{
    const auto& config = GetDynamicConfig()->DataCenterFailureDetector;

    const auto& dataCenterThresholdsMap = config->DataCenterThresholds;
    auto dataCenterThresholds = GetOrDefault(
        dataCenterThresholdsMap,
        dataCenter->GetName(),
        config->DefaultThresholds);

    auto onlineNodeCount = dataCenterStatistics.OnlineNodeCount;
    auto targetOnlineNodeCount = dataCenterIsEnabled
        ? dataCenterThresholds->OnlineNodeCountToDisable
        : dataCenterThresholds->OnlineNodeCountToEnable;
    if (onlineNodeCount < targetOnlineNodeCount) {
        auto error = TError(
            "Storage data center %Qv considered faulty: %v, needed >= %v but got %v",
            dataCenter->GetName(),
            dataCenterIsEnabled ? "enough offline nodes to disable" : "too few online nodes to enable",
            targetOnlineNodeCount,
            onlineNodeCount);
        return error;
    }

    auto totalNodeCount = onlineNodeCount + dataCenterStatistics.OfflineNodeCount;
    auto onlineFraction = static_cast<double>(onlineNodeCount) / totalNodeCount;
    auto targetFraction = dataCenterIsEnabled
        ? dataCenterThresholds->OnlineNodeFractionToDisable
        : dataCenterThresholds->OnlineNodeFractionToEnable;
    if (onlineFraction < targetFraction) {
        auto error = TError(
            "Storage data center %Qv considered faulty: %v, fraction needed >= %v but got %v",
            dataCenter->GetName(),
            dataCenterIsEnabled ? "enough offline nodes to disable" : "too few online nodes to enable",
            targetFraction,
            onlineFraction);
        return error;
    }

    return {};
}

bool TChunkPlacement::UseHostAwareReplicator() const
{
    return UseHostAwareReplicator_;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkServer
