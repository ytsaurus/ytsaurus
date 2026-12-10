#pragma once

#include "public.h"

#include "chunk_replica.h"
#include "domestic_medium.h"
#include "stored_chunk_replica.h"

#include <yt/yt/server/master/cell_master/public.h>

#include <yt/yt/server/master/node_tracker_server/node.h>
#include <yt/yt/server/master/node_tracker_server/node_tracker.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/core/misc/fenwick_tree.h>

#include <optional>

namespace NYT::NChunkServer {

////////////////////////////////////////////////////////////////////////////////

struct TLoadFactorToNodeMapItemComparator
{
    TLoadFactorToNodeMapItemComparator() = default;

    bool operator()(TLoadFactorToNodeMap::const_reference lhs, TLoadFactorToNodeMap::const_reference rhs)
    {
        return lhs.first < rhs.first;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TChunkPlacement
    : public TRefCounted
{
public:
    TChunkPlacement(
        NCellMaster::TBootstrap* bootstrap,
        TConsistentChunkPlacementPtr consistentPlacement);

    void Clear();
    void Initialize();

    void OnNodeRegistered(TNode* node);
    void OnNodeUpdated(TNode* node);
    void OnNodeUnregistered(TNode* node);
    void OnNodeDisposed(TNode* node);

    void OnDataCenterChanged(NNodeTrackerServer::TDataCenter* dataCenter);
    void OnMediumCreated(TDomesticMedium* medium);
    void OnMediumChanged();

    bool IsDataCenterFeasible(const NNodeTrackerServer::TDataCenter* dataCenter, int mediumIndex) const;
    bool IsDataCenterTemporarilyUnavailable(const NNodeTrackerServer::TDataCenter* dataCenter) const;

    THashSet<std::string> GetFaultyStorageDataCenterNames() const;

    void CheckFaultyDataCentersOnPrimaryMaster();
    void SetFaultyDataCentersOnSecondaryMaster(const THashSet<std::string>& faultyDataCenters);

    template <typename TGenericChunk>
    TNodeList AllocateWriteTargets(
        TDomesticMedium* medium,
        TGenericChunk* chunk,
        const TStoredChunkReplicaList& replicas,
        int desiredCount,
        int minCount,
        std::optional<int> replicationFactorOverride,
        const TNodeList* forbiddenNodes,
        const TNodeList* allocatedNodes,
        const std::optional<std::string>& preferredHostName,
        NChunkClient::ESessionType sessionType);

    template <typename TGenericChunk>
    TNodeList AllocateWriteTargets(
        TDomesticMedium* medium,
        TGenericChunk* chunk,
        const TStoredChunkReplicaList& replicas,
        const TChunkReplicaIndexList& replicaIndexes,
        int desiredCount,
        int minCount,
        std::optional<int> replicationFactorOverride,
        NChunkClient::ESessionType sessionType,
        TAugmentedStoredChunkReplicaPtr unsafelyPlacedReplica = {});

    TNodeList GetConsistentPlacementWriteTargets(const TChunk* chunk, int mediumIndex);

    // NB: Removal queue is stored in chunk location but actual deletion may happen
    // on different location of the same node.
    TChunkLocation* GetRemovalTarget(
        TChunkPtrWithReplicaAndMediumIndex replica,
        const TStoredChunkReplicaList& replicas);

    //! Returns the maximum replica count permitted in a rack, including data-center constraints.
    template <typename TGenericChunk>
    int GetMaxReplicasPerRack(
        int mediumIndex,
        const TGenericChunk* chunk,
        std::optional<int> replicationFactorOverride = std::nullopt) const;

    template <typename TGenericChunk>
    int GetMaxReplicasPerDataCenter(
        int mediumIndex,
        const TGenericChunk* chunk,
        const NNodeTrackerServer::TDataCenter* dataCenter,
        std::optional<int> replicationFactorOverride = std::nullopt) const;

    const std::vector<TError>& GetAlerts() const;

    bool UseHostAwareReplicator() const;

private:
    NLogging::TLogger Logger = ChunkServerLogger();

    template <typename TGenericChunk>
    class TTargetCollector;

    class TAllocationSession;

    class TWeightedRandomNodeChooser
    {
    public:
        friend class TAllocationSession;

        void InsertNodeOrCrash(TNodeId nodeId, double unscaledWeight, double loadFactor);

        // NB: This may change the order of the elements in NodeDescriptors_!
        void RemoveNode(TNodeId nodeId);
        bool Contains(TNodeId nodeId) const;
        [[nodiscard]] bool Empty() const;
        i64 Size() const;

        // NB: Here we can rely on the fact that allocation sessions cannot overlap and not use any synchronization primitives.
        TAllocationSession StartAllocationSession(int nodesToCheckBeforeGivingUpOnWriteTargetAllocation);

    private:
        static constexpr i64 WeightMultiplier_ = 100'000;

        struct TNodeDescriptor
        {
            TNodeId NodeId;
            i64 Weight = 0;
            double LoadFactor = 0.0;
        };

        TNodeId GetNode(i64 weight) const;
        i64 GetLeftBound(TNodeId nodeId) const;
        i64 GetWeight(TNodeId nodeId) const;
        double GetLoadFactor(TNodeId nodeId) const;

        std::vector<TNodeDescriptor> NodeDescriptors_;
        THashMap<TNodeId, i64> NodeToIndex_;
        TFenwickTree<i64> WeightedNodes_;
        i64 TotalSumOfWeights_ = 0;
    };

    // Allocation session picks random node using the power of two choices
    // with probabilities proportional to the io_weight of each node.
    // Does not return the node more than once within the current session.
    // NB: Worst case time complexity is O(|NodesToCheckBeforeFailing_|^2 log n).
    class TAllocationSession
    {
    public:
        friend class TWeightedRandomNodeChooser;

        [[nodiscard]] TNodeId PickRandomNode();

        //! Allocation session is considered unsuccessful iff the amount of attempts to pick a node
        // exceedes the corresponding limit.
        bool HasFailed() const;

    private:
        NLogging::TLogger Logger = ChunkServerLogger();

        struct TRemovedNodeDescriptor
        {
            TNodeId NodeId;
            i64 LeftBound = 0;
            i64 Weight = 0;

            bool operator==(const TRemovedNodeDescriptor& other) const = default;
        };

        TAllocationSession(
            TWeightedRandomNodeChooser* weightedRandomNodeChooser,
            i64 totalSumOfWeights,
            int nodesToCheckBeforeGivingUpOnWriteTargetAllocation);

        TNodeId PickOneNode();

        TWeightedRandomNodeChooser* WeightedRandomNodeChooser_;
        std::list<TRemovedNodeDescriptor> RemovedNodes_;
        i64 RemainingSumOfWeights_ = 0;
        int NodesToCheckBeforeFailing_ = 0;
        int NodesChecked_ = 0;
    };


    NCellMaster::TBootstrap* const Bootstrap_;
    const TChunkManagerConfigPtr Config_;
    const TConsistentChunkPlacementPtr ConsistentPlacement_;

    using TMediumToWeightedRandomNodeChooser = THashMap<const TDomesticMedium*, TWeightedRandomNodeChooser>;
    //! Nodes listed here must pass #IsValidWriteTargetToInsert test.
    TMediumToWeightedRandomNodeChooser MediumToNodeChooser_;

    // COMPAT(h0pless): Remove this when power of two choices will prove to be working.
    using TLoadFactorToNodeMaps = THashMap<const TDomesticMedium*, TLoadFactorToNodeMap>;
    TLoadFactorToNodeMaps MediumToLoadFactorToNode_;

    bool EnableTwoRandomChoicesWriteTargetAllocation_ = false;
    int NodesToCheckBeforeGivingUpOnWriteTargetAllocation_ = 0;
    bool IsDataCenterAware_ = false;
    bool IsDataCenterFailureDetectorEnabled_ = false;
    bool IsNodeWriteSessionLimitEnabled_ = false;
    // NB: For testing purposes only.
    bool IsNodeWriteSessionLimitForUserAllocationEnabled_ = false;
    bool UseHostAwareReplicator_ = false;

    THashSet<const NNodeTrackerServer::TDataCenter*> StorageDataCenters_;
    THashSet<const NNodeTrackerServer::TDataCenter*> BannedStorageDataCenters_;
    THashSet<const NNodeTrackerServer::TDataCenter*> TemporarilyUnavailableStorageDataCenters_;
    THashSet<const NNodeTrackerServer::TDataCenter*> FaultyStorageDataCenters_;
    TMediumMap<THashSet<const NNodeTrackerServer::TDataCenter*>> PerMediumAliveStorageDataCenters_;
    std::vector<TError> DataCenterSetErrors_;
    std::vector<TError> DataCenterFaultErrors_;

    void OnDynamicConfigChanged(NCellMaster::TDynamicClusterConfigPtr /*oldConfig*/);

    void RegisterNode(TNode* node);
    void UnregisterNode(TNode* node);

    void InsertToLoadFactorMaps(TNode* node);
    void RemoveFromLoadFactorMaps(TNode* node);

    template <typename TGenericChunk>
    TNodeList GetWriteTargets(
        TDomesticMedium* medium,
        TGenericChunk* chunk,
        const TStoredChunkReplicaList& replicas,
        const TChunkReplicaIndexList& replicaIndexes,
        int desiredCount,
        int minCount,
        NChunkClient::ESessionType sessionType,
        std::optional<int> replicationFactorOverride,
        const TNodeList* forbiddenNodes = nullptr,
        const TNodeList* allocatedNodes = nullptr,
        const std::optional<std::string>& preferredHostName = {},
        TAugmentedStoredChunkReplicaPtr unsafelyPlacedReplica = {},
        bool systemAllocation = false);

    std::optional<TNodeList> FindConsistentPlacementWriteTargets(
        TDomesticMedium* medium,
        TChunk* chunk,
        const TStoredChunkReplicaList& replicas,
        const TChunkReplicaIndexList& replicaIndexes,
        int desiredCount,
        int minCount,
        const TNodeList* forbiddenNodes,
        const TNodeList* allocatedNodes,
        TNode* preferredNode);

    TNode* FindPreferredNode(
        const std::optional<std::string>& preferredHostName,
        TDomesticMedium* medium);

    bool IsValidWriteTargetToInsert(TDomesticMedium* medium, TNode* node);

    template <typename TGenericChunk>
    bool IsValidWriteTargetToAllocate(
        TNode* node,
        const TDomesticMedium* medium,
        TTargetCollector<TGenericChunk>* collector,
        bool enableRackAwareness,
        bool enableDataCenterAwareness,
        bool enableNodeWriteSessionLimit,
        bool enableHostAwareness);
    bool IsValidWriteTargetCore(TNode* node, const TDomesticMedium* medium);

    int GetAliveStorageDataCenterCount(int mediumIndex) const;
    const THashSet<std::string>& GetStorageDataCenterNames(int mediumIndex) const;
    const THashSet<std::string>& GetBannedStorageDataCenterNames(int mediumIndex) const;
    THashSet<std::string> GetAllStorageDataCenterNames() const;

    // Preferred nodes are special: they don't come from load-factor maps and
    // thus may not have been vetted by #IsValidWriteTargetToInsert. Thus,
    // additional checking of their media is required.
    bool IsValidPreferredWriteTargetToAllocate(TNode* node, TDomesticMedium* medium);

    bool IsValidRemovalTarget(TNode* node);

    void AddSessionHint(
        TNode* node,
        int mediumIndex,
        NChunkClient::ESessionType sessionType);

    const TDynamicChunkManagerConfigPtr& GetDynamicConfig() const;
    bool IsConsistentChunkPlacementEnabled() const;

    THashSet<const NNodeTrackerServer::TDataCenter*> ComputeAliveStorageDataCenters(int mediumIndex) const;
    void RecomputeDataCenterSets();

    TError ComputeDataCenterFaultiness(
        const NNodeTrackerServer::TDataCenter* dataCenter,
        const NNodeTrackerClient::TAggregatedNodeStatistics& dataCenterStatistics,
        bool dataCenterIsEnabled) const;

    template <typename TGenericChunk>
    int DoGetMaxReplicasPerDataCenter(
        int mediumIndex,
        const TGenericChunk* chunk,
        int dataCenterCount,
        std::optional<int> replicationFactorOverride) const;

    // TODO(shakurov): consider moving this to TChunk. At the moment,
    // TChunk::GetMaxReplicasPerFailureDomain and TChunk::GetPhysicalReplicationFactor
    // respect neither global nor medium-specific RF caps. Refactor.
    template <typename TGenericChunk>
    int CapTotalReplicationFactor(int replicationFactor, const TGenericChunk* chunk, const TMedium* medium) const;

    template <typename TGenericChunk>
    int CapPerRackReplicationFactor(
        int replicationFactor,
        const TMedium* medium,
        const TGenericChunk* chunk) const;
};

DEFINE_REFCOUNTED_TYPE(TChunkPlacement)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkServer

#define CHUNK_PLACEMENT_INL_H_
#include "chunk_placement-inl.h"
#undef CHUNK_PLACEMENT_INL_H_
