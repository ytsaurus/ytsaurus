#pragma once

#include "chunk_replica.h"

#include <yt/yt/server/master/maintenance_tracker_server/maintenance_target.h>

#include <yt/yt/server/master/object_server/object.h>

#include <yt/yt/client/chunk_client/chunk_replica.h>

#include <yt/yt_proto/yt/client/node_tracker_client/proto/node.pb.h>

namespace NYT::NChunkServer {

////////////////////////////////////////////////////////////////////////////////

class TChunkLocation
    : public NObjectServer::TObject
    , public NMaintenanceTrackerServer::TMaintenanceTarget<
        TChunkLocation,
        NMaintenanceTrackerServer::EMaintenanceType::Decommission,
        NMaintenanceTrackerServer::EMaintenanceType::DisableWriteSessions>
    , public TRefTracked<TChunkLocation>
{
private:
    struct TReplicaHasher
    {
        size_t operator()(const TChunkPtrWithReplicaInfo& replica) const;
    };

    struct TReplicaEqual
    {
        bool operator()(const TChunkPtrWithReplicaInfo& lhs, const TChunkPtrWithReplicaInfo& rhs) const;
    };

public:
    // NB: Randomize replica hashing to avoid collisions during balancing.
    using TReplicaSet = THashSet<TChunkPtrWithReplicaInfo, TReplicaHasher, TReplicaEqual>;
    DEFINE_BYREF_RO_PROPERTY(TReplicaSet, Replicas);

    //! Maps replicas to the leader timestamp when this replica was registered by a client.
    using TUnapprovedReplicaMap = THashMap<TChunkPtrWithReplicaIndex, TInstant>;
    DEFINE_BYREF_RW_PROPERTY(TUnapprovedReplicaMap, UnapprovedReplicas);

    using TDestroyedReplicaSet = THashSet<NChunkClient::TChunkIdWithIndex>;
    using TDestroyedReplicaShardedSet = std::array<TDestroyedReplicaSet, ChunkShardCount>;
    DEFINE_BYREF_RO_PROPERTY(TDestroyedReplicaShardedSet, DestroyedReplicas);

    using TChunkQueue = THashSet<NChunkClient::TChunkIdWithIndex>;
    //! Key:
    //!   Encodes chunk and one of its parts (for erasure chunks only, others use GenericChunkReplicaIndex).
    //! Value:
    //!   Indicates medium where removal of this chunk is scheduled.
    DEFINE_BYREF_RW_PROPERTY(TChunkQueue, ChunkRemovalQueue);

    using TChunkSealQueue = THashMap<NChunkClient::TChunkIdWithIndex, int>;
    //! Key:
    //!   Indicates an unsealed chunk.
    //! Value:
    //!   Indicates number of failed schedule seal job attempts
    DEFINE_BYREF_RW_PROPERTY(TChunkSealQueue, ChunkSealQueue);

    //! Chunk replica announcement requests that should be sent to the node upon next heartbeat.
    //! Non-null revision means that the request was already sent and is pending confirmation.
    using TEndorsementMap = THashMap<TChunkRawPtr, NHydra::TRevision>;
    DEFINE_BYREF_RW_PROPERTY(TEndorsementMap, ReplicaEndorsements);

    DEFINE_BYVAL_RW_PROPERTY(bool, BeingDisposed);
    DEFINE_BYVAL_RW_PROPERTY(NNodeTrackerServer::TNodeRawPtr, Node);

    DEFINE_BYVAL_RW_PROPERTY(TChunkLocationUuid, Uuid);
    DEFINE_BYVAL_RW_PROPERTY(EChunkLocationState, State, EChunkLocationState::Offline);
    DEFINE_BYREF_RW_PROPERTY(TDomesticMediumPtr, MediumOverride);
    DEFINE_BYREF_RW_PROPERTY(NNodeTrackerClient::NProto::TChunkLocationStatistics, Statistics);
    DEFINE_BYVAL_RW_PROPERTY(TInstant, LastSeenTime);

public:
    using TObject::TObject;

    // TODO(kvk1920): Use TDomesticMedium* here.
    int GetEffectiveMediumIndex() const;

    NNodeTrackerClient::TChunkLocationIndex GetIndex() const;

    // COMPAT(aleksandra-zh);
    void SetId(NObjectServer::TObjectId id);

    bool IsRegisteredOrOnline() const;

    void ReserveReplicas(int sizeHint);

    //! Returns |true| if the replica was actually added.
    bool AddReplica(TChunkPtrWithReplicaInfo replica);
    //! Returns |true| if the replica was approved.
    bool RemoveReplica(TChunkPtrWithReplicaIndex replica);

    bool HasReplica(TChunkPtrWithReplicaIndex replica) const;
    TChunkPtrWithReplicaInfo PickRandomReplica();
    void ClearReplicas();

    void AddUnapprovedReplica(TChunkPtrWithReplicaIndex replica, TInstant timestamp);
    bool HasUnapprovedReplica(TChunkPtrWithReplicaIndex replica) const;
    void ApproveReplica(TChunkPtrWithReplicaInfo replica);

    bool AddDestroyedReplica(const NChunkClient::TChunkIdWithIndex& replica);
    bool RemoveDestroyedReplica(const NChunkClient::TChunkIdWithIndex& replica);
    bool HasDestroyedReplica(const NChunkClient::TChunkIdWithIndex& replica);
    void ClearDestroyedReplicas();

    i64 GetDestroyedReplicasCount() const;
    const TDestroyedReplicaSet& GetDestroyedReplicaSet(int shardId) const;

    class TDestroyedReplicasIterator;
    void SetDestroyedReplicasIterator(TDestroyedReplicasIterator iterator, int shardId);
    void ResetDestroyedReplicasIterator();
    TDestroyedReplicasIterator GetDestroyedReplicasIterator(int shardId) const;

    void AddToChunkRemovalQueue(const NChunkClient::TChunkIdWithIndex& replica);
    void RemoveFromChunkRemovalQueue(const NChunkClient::TChunkIdWithIndex& replica);

    void AddToChunkSealQueue(const NChunkClient::TChunkIdWithIndex& replica);
    void RemoveFromChunkSealQueue(const NChunkClient::TChunkIdWithIndex& replica);

    void ShrinkHashTables();
    void Reset();

    struct TLoadScratchData;
    TLoadScratchData* GetLoadScratchData() const;
    void ResetLoadScratchData();

private:
    // TODO(kvk1920): TStrongObjectPtr<TDomesticMedium> EffectiveMedium.
    TReplicaSet::iterator RandomReplicaIter_;
    std::array<TDestroyedReplicaSet::const_iterator, ChunkShardCount> DestroyedReplicasIterators_;

    std::unique_ptr<TLoadScratchData> LoadScratchData_;

    bool DoRemoveReplica(TChunkPtrWithReplicaIndex replica);
    bool DoAddReplica(TChunkPtrWithReplicaInfo replica);
    bool DoHasReplica(TChunkPtrWithReplicaInfo replica) const;

    using TSaveContext = NCellMaster::TSaveContext;
    using TLoadContext = NCellMaster::TLoadContext;
    PHOENIX_DECLARE_TYPE(TChunkLocation, 0xc0838bf2);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TChunkLocation);
};

DEFINE_MASTER_OBJECT_TYPE(TChunkLocation)

////////////////////////////////////////////////////////////////////////////////

class TChunkLocation::TDestroyedReplicasIterator
{
public:
    friend class TChunkLocation;

    TDestroyedReplicasIterator(
        const TDestroyedReplicaSet& replicas,
        TDestroyedReplicaSet::const_iterator start);

    TDestroyedReplicasIterator(const TDestroyedReplicasIterator&) = default;
    TDestroyedReplicasIterator& operator=(const TDestroyedReplicasIterator&) = default;

    //! Returns current destroyed replica.
    NChunkClient::TChunkIdWithIndex operator*() const;

    //! Returns |false| if all replicas were traversed.
    bool Advance();

    //! Returns advanced iterator like std::next().
    TDestroyedReplicasIterator GetNext() const;

private:
    const TDestroyedReplicaSet* Replicas_;
    TDestroyedReplicaSet::const_iterator Start_;
    TDestroyedReplicaSet::const_iterator Current_;
};

struct TChunkLocation::TLoadScratchData
{
    explicit TLoadScratchData(size_t replicaCount);

    std::atomic<int> CurrentReplicaIndex;
    std::vector<TChunkPtrWithReplicaInfo> Replicas;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChunkServer

namespace NYT {

////////////////////////////////////////////////////////////////////////////////

// COMPAT(kvk1920): remove after 24.2.
// NB: In most cases pointer to |TChunkLocation| could be either real or
// imaginary but there are rare cases when we know exact type of location. In
// those cases use |TRawNonversionedObjectPtrSerializer|.
template <class C>
struct TSerializerTraits<NChunkServer::TChunkLocationRawPtr, C>
{
    struct TSerializer
    {
        static void Save(
            NCellMaster::TSaveContext& context,
            NChunkServer::TChunkLocationRawPtr location);
        static void Load(
            NCellMaster::TLoadContext& context,
            NChunkServer::TChunkLocationRawPtr& location);
    };

    using TComparer = NObjectServer::TObjectIdComparer;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT

#define CHUNK_LOCATION_INL_H_
#include "chunk_location-inl.h"
#undef CHUNK_LOCATION_INL_H_
