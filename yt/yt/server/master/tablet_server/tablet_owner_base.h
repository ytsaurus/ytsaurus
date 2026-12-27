#pragma once

#include "public.h"
#include "tablet_statistics.h"

#include <yt/yt/server/master/chunk_server/chunk_owner_base.h>

#include <yt/yt/server/lib/misc/assert_sizeof.h>

#include <yt/yt/core/phoenix/yson_decl.h>

namespace NYT::NTabletServer {

////////////////////////////////////////////////////////////////////////////////

class TTabletOwnerBase
    : public NChunkServer::TChunkOwnerBase
{
private:
    using TTabletStateIndexedVector = TEnumIndexedArray<
        NTabletClient::ETabletState,
        int,
        NTabletClient::MinValidTabletState,
        NTabletClient::MaxValidTabletState>;
    using TTabletList = std::vector<TTabletBaseRawPtr>;

    struct TTabletOwnerAttributes
    {
        TTabletList Tablets;
        TTabletStateIndexedVector TabletCountByState;
        TTabletStateIndexedVector TabletCountByExpectedState;

        i64 TabletMasterMemoryUsage = 0;
        int TabletErrorCount = 0;

        NYPath::TYPath MountPath;

        TTabletResources ExternalTabletResourceUsage;

        NTabletClient::ETabletState ActualTabletState = NTabletClient::ETabletState::Unmounted;
        NTabletClient::ETabletState ExpectedTabletState = NTabletClient::ETabletState::Unmounted;
        NTransactionClient::TTransactionId LastMountTransactionId;
        NTransactionClient::TTransactionId PrimaryLastMountTransactionId;
        NTransactionClient::TTransactionId CurrentMountTransactionId;

        TTabletStatisticsAggregate TabletStatistics;

        NTabletClient::EInMemoryMode InMemoryMode = NTabletClient::EInMemoryMode::None;

        NHydra::TRevision SettingsUpdateRevision = NHydra::NullRevision;
        int RemountNeededTabletCount = 0;

        void CopyFrom(const TTabletOwnerAttributes* other);
        void SerializeNode(NCypressServer::TSerializeNodeContext* context) const;
        void MaterializeNode(NCypressServer::TMaterializeNodeContext* context);

        PHOENIX_DECLARE_TYPE(TTabletOwnerAttributes, 0x845e811c);
        PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(TTabletOwnerAttributes);
    };

    friend void Serialize(const TTabletOwnerAttributes& value, NYson::IYsonConsumer* consumer);

public:
    DECLARE_EXTRA_PROPERTY_HOLDER(TTabletOwnerAttributes, TabletOwnerAttributes);
    DEFINE_BYVAL_RW_EXTRA_PROPERTY(TabletOwnerAttributes, InMemoryMode);
    DEFINE_BYREF_RW_EXTRA_PROPERTY(TabletOwnerAttributes, TabletCountByState);
    DEFINE_BYREF_RW_EXTRA_PROPERTY(TabletOwnerAttributes, TabletCountByExpectedState);
    DEFINE_BYREF_RW_EXTRA_PROPERTY(TabletOwnerAttributes, Tablets);

    DEFINE_BYVAL_RW_EXTRA_PROPERTY(TabletOwnerAttributes, TabletMasterMemoryUsage);
    DEFINE_BYVAL_RW_EXTRA_PROPERTY(TabletOwnerAttributes, TabletErrorCount);

    DEFINE_BYVAL_RW_EXTRA_PROPERTY(TabletOwnerAttributes, MountPath);

    DEFINE_BYVAL_RW_EXTRA_PROPERTY(TabletOwnerAttributes, ExternalTabletResourceUsage);

    DEFINE_BYVAL_RW_EXTRA_PROPERTY(TabletOwnerAttributes, ActualTabletState);
    DEFINE_BYVAL_RW_EXTRA_PROPERTY(TabletOwnerAttributes, ExpectedTabletState);

    DEFINE_BYVAL_RW_EXTRA_PROPERTY(TabletOwnerAttributes, LastMountTransactionId);
    DEFINE_BYVAL_RW_EXTRA_PROPERTY(TabletOwnerAttributes, PrimaryLastMountTransactionId);
    DEFINE_BYVAL_RW_EXTRA_PROPERTY(TabletOwnerAttributes, CurrentMountTransactionId);

    DEFINE_BYVAL_EXTRA_AGGREGATE_PROPERTY(TabletOwnerAttributes, TabletStatistics);

    DEFINE_BYVAL_RW_EXTRA_PROPERTY(TabletOwnerAttributes, SettingsUpdateRevision);
    DEFINE_BYVAL_RW_EXTRA_PROPERTY(TabletOwnerAttributes, RemountNeededTabletCount);

    using TChunkOwnerBase::TChunkOwnerBase;

    TTabletOwnerBase* GetTrunkNode();
    const TTabletOwnerBase* GetTrunkNode() const;

    //! Returns the bundle of the trunk node; safe to call for branched nodes.
    TTabletCellBundleRawPtr GetTabletCellBundle() const;
    //! Only trunk nodes carry a tablet cell bundle.
    //! NB: Prefer ITabletManager::SetTabletCellBundle, which also updates resource accounting.
    void SetTabletCellBundle(TTabletCellBundle* cellBundle);

    NSecurityServer::TDetailedMasterMemory GetDetailedMasterMemoryUsage() const override;
    void RecomputeTabletMasterMemoryUsage();

    // COMPAT(gritukan): Remove after RecomputeTabletErrorCount.
    void RecomputeTabletErrorCount();

    TTabletResources GetTabletResourceUsage() const override;

    NTabletClient::ETabletState GetTabletState() const;

    NTabletClient::ETabletState ComputeActualTabletState() const;

    void UpdateExpectedTabletState(NTabletClient::ETabletState state);

    void ValidateNoCurrentMountTransaction(TStringBuf message) const;
    void ValidateTabletStateFixed(TStringBuf message) const;
    void ValidateAllTabletsFrozenOrUnmounted(TStringBuf message) const;
    void ValidateAllTabletsUnmounted(TStringBuf message) const;

    virtual void ValidateMount() const;
    virtual void ValidateUnmount() const;
    virtual void ValidateRemount() const;
    virtual void ValidateFreeze() const;
    virtual void ValidateUnfreeze() const;
    virtual void ValidateReshard(
        const NCellMaster::TBootstrap* bootstrap,
        int firstTabletIndex,
        int lastTabletIndex,
        int newTabletCount,
        const std::vector<NTableClient::TLegacyOwningKey>& pivotKeys,
        const std::vector<i64>& trimmedRowCounts,
        const std::vector<i64>& cumulativeDataWeights) const;

    void LockCurrentMountTransaction(NTransactionClient::TTransactionId transactionId);
    void UnlockCurrentMountTransaction(NTransactionClient::TTransactionId transactionId);

    void OnRemountNeeded();

private:
    TTabletCellBundlePtr TabletCellBundle_;

    void ValidateExpectedTabletState(TStringBuf message, bool allowFrozen) const;

    PHOENIX_DECLARE_POLYMORPHIC_TYPE(TTabletOwnerBase, 0xd1f3a7c2);
    PHOENIX_DECLARE_YSON_DUMPABLE_POLYMORPHIC_MIXIN(TTabletOwnerBase);
};

DEFINE_MASTER_OBJECT_TYPE(TTabletOwnerBase)

// Think twice before increasing this.
YT_STATIC_ASSERT_SIZEOF_SANITY(TTabletOwnerBase, 600);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletServer
