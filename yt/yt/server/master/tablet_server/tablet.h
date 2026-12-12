#pragma once

#include "public.h"

#include "tablet_base.h"

#include <yt/yt/server/master/cell_master/public.h>

#include <yt/yt/server/master/object_server/object.h>

#include <yt/yt/server/master/table_server/public.h>

#include <yt/yt/server/master/transaction_server/public.h>

#include <yt/yt/server/master/chunk_server/public.h>

#include <yt/yt/server/lib/tablet_node/public.h>

#include <yt/yt/server/lib/tablet_node/performance_counters.h>

#include <yt/yt/server/lib/tablet_server/originator_tablet.h>

#include <yt/yt/ytlib/tablet_client/backup.h>

#include <yt/yt/ytlib/tablet_client/proto/heartbeat.pb.h>

#include <yt/yt/client/chaos_client/replication_card.h>

#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/core/misc/aggregate_property.h>

#include <yt/yt/core/phoenix/type_decl.h>
#include <yt/yt/core/phoenix/yson_decl.h>

#include <library/cpp/yt/misc/enum.h>
#include <library/cpp/yt/misc/property.h>

#include <library/cpp/yt/memory/ref_tracked.h>

#include <optional>

namespace NYT::NTabletServer {

////////////////////////////////////////////////////////////////////////////////

class TTableReplicaInfo
{
public:
    DEFINE_BYVAL_RW_PROPERTY(ETableReplicaState, State, ETableReplicaState::None);
    DEFINE_BYVAL_RW_PROPERTY(i64, CommittedReplicationRowIndex, 0);
    DEFINE_BYVAL_RW_PROPERTY(NTransactionClient::TTimestamp, CurrentReplicationTimestamp, NTransactionClient::NullTimestamp);
    DEFINE_BYVAL_RW_PROPERTY(bool, HasError);

public:
    void Populate(NTabletClient::NProto::TTableReplicaStatistics* statistics) const;
    void MergeFrom(const NTabletClient::NProto::TTableReplicaStatistics& statistics);

private:
    using TSaveContext = NCellMaster::TSaveContext;
    using TLoadContext = NCellMaster::TLoadContext;

    PHOENIX_DECLARE_TYPE(TTableReplicaInfo, 0x67ef0fd7);
    PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(TTableReplicaInfo);
};

////////////////////////////////////////////////////////////////////////////////

struct TBackupCutoffDescriptor
{
    // Ordered tables.
    i64 CutoffRowIndex = 0;
    TStoreId NextDynamicStoreId;

    // Sorted tables.
    THashSet<NTabletClient::TDynamicStoreId> DynamicStoreIdsToKeep;

    using TSaveContext = NCellMaster::TSaveContext;
    using TLoadContext = NCellMaster::TLoadContext;

    PHOENIX_DECLARE_TYPE(TBackupCutoffDescriptor, 0x62f44159);
    PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(TBackupCutoffDescriptor);
};

void FormatValue(TStringBuilderBase* builder, const TBackupCutoffDescriptor& descriptor, TStringBuf spec);

void FromProto(
    TBackupCutoffDescriptor* descriptor,
    const NProto::TBackupCutoffDescriptor& protoDescriptor);

////////////////////////////////////////////////////////////////////////////////

class TTablet
    : public TTabletBase
    , public TRefTracked<TTablet>
{
public:
    DEFINE_BYVAL_RW_PROPERTY(NTableClient::TLegacyOwningKey, PivotKey);
    DEFINE_BYREF_RW_PROPERTY(NTabletClient::NProto::TTabletStatistics, NodeStatistics);
    DEFINE_BYREF_RW_PROPERTY(NTabletClient::NProto::TTabletStatistics, AuxiliaryNodeStatistics);
    DEFINE_BYREF_RW_PROPERTY(NTabletNode::TTabletPerformanceCounters, PerformanceCounters);
    DEFINE_BYREF_RW_PROPERTY(std::vector<TOriginatorTablet>, OriginatorTablets);
    //! Only used for ordered tablets.
    DEFINE_BYVAL_RW_PROPERTY(i64, TrimmedRowCount);

    DEFINE_BYVAL_RW_PROPERTY(i64, ReplicationErrorCount);

    using TReplicaMap = THashMap<NObjectServer::TWeakObjectPtr<TTableReplica>, TTableReplicaInfo>;
    DEFINE_BYREF_RW_PROPERTY(TReplicaMap, Replicas);

    DEFINE_BYVAL_RW_PROPERTY(
        NTransactionClient::TTimestamp,
        RetainedTimestamp,
        NTransactionClient::MinTimestamp);

    // Timestamp used on tablet node to check conflicts with versions from removed stores.
    // More in NTabletNode::TTablet.
    // It is updated only on unmount/freeze, so for example it is not updated on tablet's chunks update when tablet is unmounted.
    // As this timestamp stored on master only to persist value for unmounted tablets, the lack of updates does not cause any problems.
    DEFINE_BYVAL_RW_PROPERTY(
        NTransactionClient::TTimestamp,
        ConflictHorizonTimestamp,
        NTransactionClient::MinTimestamp);

    using TUnconfirmedDynamicTableLocksSet = THashSet<NTransactionClient::TTransactionId>;
    DEFINE_BYREF_RW_PROPERTY(TUnconfirmedDynamicTableLocksSet, UnconfirmedDynamicTableLocks);

    DEFINE_BYREF_RW_PROPERTY(std::vector<TStoreId>, EdenStoreIds);
    DEFINE_BYREF_RW_PROPERTY(THashSet<NChunkServer::TDynamicStoreRawPtr>, DynamicStores);

    DECLARE_BYVAL_RW_PROPERTY(ETabletBackupState, BackupState);
    DEFINE_BYREF_RW_PROPERTY(std::optional<TBackupCutoffDescriptor>, BackupCutoffDescriptor);

    using TIdIndexedReplicaMap = THashMap<TTableReplicaId, TTableReplicaInfo>;
    DEFINE_BYREF_RW_PROPERTY(TIdIndexedReplicaMap, BackedUpReplicaInfos);

    DEFINE_BYREF_RW_PROPERTY(NChaosClient::TReplicationProgress, ReplicationProgress);

    using TProlongedChunks = THashSet<NChunkClient::TChunkId>;
    DEFINE_BYREF_RW_PROPERTY(TProlongedChunks, ProlongedChunks);

public:
    using TTabletBase::TTabletBase;

    explicit TTablet(TTabletId tablet);

    std::string GetLowercaseObjectName() const override;
    std::string GetCapitalizedObjectName() const override;
    NYPath::TYPath GetObjectPath() const override;

    NTableServer::TTableNode* GetTable() const;

    void SetOwner(TTabletOwnerBase* owner) override;

    void CopyFrom(const TTabletBase& other) override;

    TTableReplicaInfo* FindReplicaInfo(const TTableReplica* replica);
    TTableReplicaInfo* GetReplicaInfo(const TTableReplica* replica);
    TDuration ComputeReplicationLagTime(
        NTransactionClient::TTimestamp latestTimestamp,
        const TTableReplicaInfo& replicaInfo,
        NTransactionClient::TTimestamp startReplicationTimestamp) const;

    TTabletStatistics GetTabletStatistics(bool fromAuxiliaryCell = false) const override;

    i64 GetTabletMasterMemoryUsage() const override;

    i64 GetHunkDataWeight() const;
    i64 GetHunkDataSize() const;

    void CheckedSetBackupState(ETabletBackupState previous, ETabletBackupState next);

    void ValidateUnmount() override;
    void ValidateReshardRemove() const override;

    NTableClient::TOwningKeyBound GetPivotKeyBound() const;

private:
    ETabletBackupState BackupState_ = ETabletBackupState::None;

    PHOENIX_DECLARE_POLYMORPHIC_TYPE(TTablet, 0x4148f61b);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TTablet);
};

DEFINE_MASTER_OBJECT_TYPE(TTablet)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletServer
