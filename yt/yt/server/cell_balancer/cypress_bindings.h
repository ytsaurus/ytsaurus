#pragma once

#include "private.h"
#include "public.h"

#include <yt/yt/client/bundle_controller_client/bundle_controller_settings.h>

#include <yt/yt/core/ytree/yson_struct.h>

#include <yt/yt/server/cell_balancer/bundle_mutation.h>

namespace NYT::NCellBalancer {

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TBundleArea)
DECLARE_REFCOUNTED_STRUCT(TChaosBundleInfo)
DECLARE_REFCOUNTED_STRUCT(TResourceLimits)
DECLARE_REFCOUNTED_STRUCT(THulkInstanceResources)
DECLARE_REFCOUNTED_STRUCT(TBundleSystemOptions)
DECLARE_REFCOUNTED_STRUCT(TAllocationRequestSpec)
DECLARE_REFCOUNTED_STRUCT(TAllocationRequestStatus)
DECLARE_REFCOUNTED_STRUCT(TDeallocationRequestSpec)
DECLARE_REFCOUNTED_STRUCT(TDeallocationRequestStatus)
DECLARE_REFCOUNTED_STRUCT(TTabletNodeMemoryStatistics)
DECLARE_REFCOUNTED_STRUCT(TMemoryCategory)
DECLARE_REFCOUNTED_STRUCT(TTabletNodeStatistics)
DECLARE_REFCOUNTED_STRUCT(TTabletCellStatus)
DECLARE_REFCOUNTED_STRUCT(TTabletCellPeer)
DECLARE_REFCOUNTED_STRUCT(TTabletSlot)
DECLARE_REFCOUNTED_STRUCT(TRpcProxyAlive)
DECLARE_REFCOUNTED_STRUCT(TCmsMaintenanceRequest)
DECLARE_REFCOUNTED_STRUCT(TNodeTagFilterOperationState)
DECLARE_REFCOUNTED_STRUCT(TMediumThroughputLimits)
DECLARE_REFCOUNTED_STRUCT(TAbcInfo)
DECLARE_REFCOUNTED_STRUCT(TCellTagInfo)
DECLARE_REFCOUNTED_STRUCT(TGlobalCellRegistry)
DECLARE_REFCOUNTED_STRUCT(TDrillsModeOperationState)
DECLARE_REFCOUNTED_STRUCT(TDrillsModeState)

using TChaosCellId = NObjectClient::TObjectId;

constexpr int YTRoleTypeTabNode = 1;
constexpr int YTRoleTypeRpcProxy = 3;

inline static const std::string InstanceStateOnline = "online";
inline static const std::string InstanceStateOffline = "offline";

inline static const std::string TabletSlotStateEmpty = "none";

inline static const std::string PeerStateLeading = "leading";

inline static const std::string DeallocationStrategyHulkRequest = "hulk_deallocation_request";
inline static const std::string DeallocationStrategyReturnToBB = "return_to_bundle_balancer";
inline static const std::string DeallocationStrategyReturnToSpareBundle = "return_to_spare_bundle";

inline static const std::string TrashRole = "trash-role";
inline static const std::string DefaultRole = "default";

////////////////////////////////////////////////////////////////////////////////

struct TSysConfig
    : public NYTree::TYsonStruct
{
    bool DisableBundleController;

    REGISTER_YSON_STRUCT(TSysConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSysConfig)

////////////////////////////////////////////////////////////////////////////////

struct TResourceQuota
    : public NYTree::TYsonStruct
{
    double Cpu;
    i64 Memory;
    // Bytes per second.
    i64 Network;

    int Vcpu() const;

    REGISTER_YSON_STRUCT(TResourceQuota);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TResourceQuota)

////////////////////////////////////////////////////////////////////////////////

struct TResourceLimits
    : public NYTree::TYsonStruct
{
    i64 TabletStaticMemory;

    REGISTER_YSON_STRUCT(TResourceLimits);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TResourceLimits)

////////////////////////////////////////////////////////////////////////////////

struct THulkInstanceResources
    : public NYTree::TYsonStruct
{
    int Vcpu;
    i64 MemoryMb;
    // Bytes per second.
    std::optional<i64> NetworkBandwidth;

    THulkInstanceResources& operator=(const NBundleControllerClient::TInstanceResources& resources);

    REGISTER_YSON_STRUCT(THulkInstanceResources);
    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(THulkInstanceResources)

////////////////////////////////////////////////////////////////////////////////

void ConvertToInstanceResources(NBundleControllerClient::TInstanceResources& resources, const THulkInstanceResources& hulkResources);

////////////////////////////////////////////////////////////////////////////////

struct TBundleConfigBase
    : public NYTree::TYsonStruct
{
    int TabletNodeCount;
    int RpcProxyCount;
    NBundleControllerClient::TInstanceResourcesPtr TabletNodeResourceGuarantee;
    NBundleControllerClient::TInstanceResourcesPtr RpcProxyResourceGuarantee;
    NBundleControllerClient::TCpuLimitsPtr CpuLimits;
    NBundleControllerClient::TMemoryLimitsPtr MemoryLimits;
    THashMap<std::string, TMediumThroughputLimitsPtr> MediumThroughputLimits;
    THashMap<std::string, double> FairSharePoolWeights;
    bool InitChaosBundles;
    int AdditionalChaosCellCount;
    bool EnableDrillsMode;
    std::optional<int> RedundantRpcProxyDataCenterCount;

    THashSet<std::string> ForbiddenDataCenters;
    THashSet<std::string> NodesForbiddenDataCenters;
    THashSet<std::string> RpcProxiesForbiddenDataCenters;

    REGISTER_YSON_STRUCT(TBundleConfigBase);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBundleConfigBase)

////////////////////////////////////////////////////////////////////////////////

struct TBundleConfig
    : public TBundleConfigBase
{
    THashMap<std::string, TBundleConfigBasePtr> AdditionalZones;

    REGISTER_YSON_STRUCT(TBundleConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBundleConfig)

////////////////////////////////////////////////////////////////////////////////

struct TTabletCellStatus
    : public NYTree::TYsonStruct
{
    std::string Health;
    bool Decommissioned;

    REGISTER_YSON_STRUCT(TTabletCellStatus);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTabletCellStatus)

////////////////////////////////////////////////////////////////////////////////

struct TTabletCellPeer
    : public NYTree::TYsonStruct
{
    std::string Address;
    std::string State;
    std::string LastSeenState;
    TInstant LastSeenTime;

    REGISTER_YSON_STRUCT(TTabletCellPeer);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTabletCellPeer)

////////////////////////////////////////////////////////////////////////////////

struct TAbcInfo
    : public NYTree::TYsonStruct
{
    std::optional<int> Id;
    std::optional<std::string> Name;
    std::optional<std::string> Slug;

    REGISTER_YSON_STRUCT(TAbcInfo);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TAbcInfo)

////////////////////////////////////////////////////////////////////////////////

struct TCellTagInfo
    : public NYTree::TYsonStruct
{
    std::string Area;
    std::string CellBundle;
    TChaosCellId CellId;

    REGISTER_YSON_STRUCT(TCellTagInfo);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCellTagInfo)

////////////////////////////////////////////////////////////////////////////////

struct TGlobalCellRegistry
    : public NYTree::TYsonStruct
{
    ui16 CellTagRangeBegin;
    ui16 CellTagRangeEnd;
    ui16 CellTagLast;

    THashMap<NObjectClient::TCellTag, TCellTagInfoPtr> CellTags;
    THashMap<NObjectClient::TCellTag, TCellTagInfoPtr> AdditionalCellTags;

    REGISTER_YSON_STRUCT(TGlobalCellRegistry);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TGlobalCellRegistry)

////////////////////////////////////////////////////////////////////////////////

struct TTabletCellInfo
    : public NYTree::TYsonStruct
{
    std::vector<TTabletCellPeerPtr> Peers;

    REGISTER_YSON_STRUCT(TTabletCellInfo);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTabletCellInfo)

////////////////////////////////////////////////////////////////////////////////

struct TBundleInfo
    : public NYTree::TYsonStruct
{
    NTabletClient::ETabletCellHealth Health;
    std::string Zone;
    std::string NodeTagFilter;
    std::optional<std::string> ShortName;
    std::optional<std::string> RpcProxyRole;
    THashMap<std::string, TBundleAreaPtr> Areas;

    bool EnableBundleController;
    bool EnableInstanceAllocation;
    bool EnableTabletCellManagement;
    bool EnableNodeTagFilterManagement;
    bool EnableTabletNodeDynamicConfig;
    bool EnableRpcProxyManagement;
    bool EnableSystemAccountManagement;
    bool EnableResourceLimitsManagement;

    bool MuteTabletCellsCheck;
    bool MuteTabletCellSnapshotsCheck;

    TBundleConfigPtr TargetConfig;
    std::vector<std::string> TabletCellIds;

    TBundleSystemOptionsPtr Options;
    TResourceQuotaPtr ResourceQuota;
    THashMap<std::string, TResourceQuotaPtr> AdditionalZoneResourceQuotas;
    TResourceLimitsPtr ResourceLimits;

    double SystemAccountQuotaMultiplier;

    std::string FolderId;
    TAbcInfoPtr Abc;
    bool BundleHotfix;

    // Not registered as YSON struct field.
    bool Spare = false;

    REGISTER_YSON_STRUCT(TBundleInfo);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBundleInfo)

////////////////////////////////////////////////////////////////////////////////

struct TBundleArea
    : public NYTree::TYsonStruct
{
    std::string Id;
    int CellCount;
    std::string NodeTagFilter;

    REGISTER_YSON_STRUCT(TBundleArea);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBundleArea)

////////////////////////////////////////////////////////////////////////////////

struct TChaosBundleInfo
    : public NYTree::TYsonStruct
{
    std::string Id;
    THashSet<TChaosCellId> ChaosCellIds;
    TBundleSystemOptionsPtr Options;
    THashMap<std::string, TBundleAreaPtr> Areas;
    THashSet<TChaosCellId> MetadataCellIds;

    REGISTER_YSON_STRUCT(TChaosBundleInfo);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TChaosBundleInfo)

////////////////////////////////////////////////////////////////////////////////

struct TDataCenterInfo
    : public NYTree::TYsonStruct
{
    std::string YPCluster;
    std::string TabletNodeNannyService;
    std::string RpcProxyNannyService;

    bool Forbidden;
    bool NodesForbidden;
    bool RpcProxiesForbidden;

    REGISTER_YSON_STRUCT(TDataCenterInfo);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDataCenterInfo)

////////////////////////////////////////////////////////////////////////////////

struct TZoneInfo
    : public NYTree::TYsonStruct
{
    std::string DefaultYPCluster;
    std::string DefaultTabletNodeNannyService;
    std::string DefaultRpcProxyNannyService;

    std::optional<std::string> ShortName;

    std::optional<int> MaxTabletNodeCount;
    std::optional<int> MaxRpcProxyCount;

    THashMap<std::string, NBundleControllerClient::TInstanceSizePtr> TabletNodeSizes;
    THashMap<std::string, NBundleControllerClient::TInstanceSizePtr> RpcProxySizes;

    NBundleControllerClient::TMemoryLimitBoundsPtr TabletNodeMemoryLimitBounds;

    TBundleConfigPtr SpareTargetConfig;
    std::string SpareBundleName;
    double DisruptedThresholdFactor;

    bool RequiresMinusOneRackGuarantee;
    int RedundantDataCenterCount;
    std::optional<int> QuotaDataCenterCount;

    THashMap<std::string, TDataCenterInfoPtr> DataCenters;

    REGISTER_YSON_STRUCT(TZoneInfo);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TZoneInfo)

////////////////////////////////////////////////////////////////////////////////

struct TAllocationRequestSpec
    : public NYTree::TYsonStruct
{
    std::string YPCluster;
    std::string NannyService;
    THulkInstanceResourcesPtr ResourceRequest;
    std::string PodIdTemplate;
    int InstanceRole;
    std::optional<std::string> HostTagFilter;

    REGISTER_YSON_STRUCT(TAllocationRequestSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TAllocationRequestSpec)

////////////////////////////////////////////////////////////////////////////////

struct TAllocationRequestStatus
    : public NYTree::TYsonStruct
{
    std::string State;
    std::string YPCluster;
    std::string NodeId;
    std::string PodId;

    REGISTER_YSON_STRUCT(TAllocationRequestStatus);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TAllocationRequestStatus)

////////////////////////////////////////////////////////////////////////////////

struct TAllocationRequest
    : public NYTree::TYsonStruct
    , public TBundleNameMixin
{
    TAllocationRequestSpecPtr Spec;
    TAllocationRequestStatusPtr Status;

    REGISTER_YSON_STRUCT(TAllocationRequest);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TAllocationRequest)

////////////////////////////////////////////////////////////////////////////////

struct TDeallocationRequestSpec
    : public NYTree::TYsonStruct
{
    std::string YPCluster;
    std::string PodId;
    int InstanceRole;

    REGISTER_YSON_STRUCT(TDeallocationRequestSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDeallocationRequestSpec)

////////////////////////////////////////////////////////////////////////////////

struct TDeallocationRequestStatus
    : public NYTree::TYsonStruct
{
    std::string State;

    REGISTER_YSON_STRUCT(TDeallocationRequestStatus);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDeallocationRequestStatus)

////////////////////////////////////////////////////////////////////////////////

struct TDeallocationRequest
    : public NYTree::TYsonStruct
    , public TBundleNameMixin
{
    TDeallocationRequestSpecPtr Spec;
    TDeallocationRequestStatusPtr Status;

    REGISTER_YSON_STRUCT(TDeallocationRequest);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDeallocationRequest)

////////////////////////////////////////////////////////////////////////////////

struct TAllocationRequestState
    : public NYTree::TYsonStruct
{
    TInstant CreationTime;
    std::string PodIdTemplate;
    std::optional<std::string> Zone;
    std::optional<std::string> DataCenter;

    REGISTER_YSON_STRUCT(TAllocationRequestState);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TAllocationRequestState)

////////////////////////////////////////////////////////////////////////////////

struct TStuckAllocation
    : public NYTree::TYsonStruct
{
    std::string BundleName;
    std::string InstanceType;
    TAllocationRequestStatePtr AllocationState;

    REGISTER_YSON_STRUCT(TStuckAllocation);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStuckAllocation)

////////////////////////////////////////////////////////////////////////////////

struct TDeallocationRequestState
    : public NYTree::TYsonStruct
{
    TInstant CreationTime;
    std::string InstanceName;
    std::string Strategy;
    std::optional<std::string> Zone;
    std::optional<std::string> DataCenter;

    bool HulkRequestCreated;

    REGISTER_YSON_STRUCT(TDeallocationRequestState);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDeallocationRequestState)

////////////////////////////////////////////////////////////////////////////////

struct TRemovingTabletCellState
    : public NYTree::TYsonStruct
{
    TInstant RemovedTime;

    REGISTER_YSON_STRUCT(TRemovingTabletCellState);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TRemovingTabletCellState)

////////////////////////////////////////////////////////////////////////////////

struct TNodeTagFilterOperationState
    : public NYTree::TYsonStruct
{
    TInstant CreationTime;

    REGISTER_YSON_STRUCT(TNodeTagFilterOperationState);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TNodeTagFilterOperationState)

////////////////////////////////////////////////////////////////////////////////

struct TDrillsModeOperationState
    : public NYTree::TYsonStruct
{
    TInstant CreationTime;

    REGISTER_YSON_STRUCT(TDrillsModeOperationState);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDrillsModeOperationState)

////////////////////////////////////////////////////////////////////////////////

struct TDrillsModeState
    : public NYTree::TYsonStruct
{
    TDrillsModeOperationStatePtr TurningOn;
    TDrillsModeOperationStatePtr TurningOff;

    REGISTER_YSON_STRUCT(TDrillsModeState);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDrillsModeState)

////////////////////////////////////////////////////////////////////////////////

struct TBundleControllerState
    : public NYTree::TYsonStruct
{
    TIndexedEntries<TAllocationRequestState> NodeAllocations;
    TIndexedEntries<TDeallocationRequestState> NodeDeallocations;
    TIndexedEntries<TRemovingTabletCellState> RemovingCells;

    TIndexedEntries<TAllocationRequestState> ProxyAllocations;
    TIndexedEntries<TDeallocationRequestState> ProxyDeallocations;

    TIndexedEntries<TNodeTagFilterOperationState> BundleNodeAssignments;
    TIndexedEntries<TNodeTagFilterOperationState> SpareNodeAssignments;

    // Here "releasement" is used as the opposite of "assignment"
    TIndexedEntries<TNodeTagFilterOperationState> BundleNodeReleasements;
    TIndexedEntries<TNodeTagFilterOperationState> SpareNodeReleasements;

    TDrillsModeStatePtr DrillsMode;

    REGISTER_YSON_STRUCT(TBundleControllerState);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBundleControllerState)

////////////////////////////////////////////////////////////////////////////////

struct TBundleControllerInstanceAnnotations
    : public NYTree::TYsonStruct
{
    std::string YPCluster;
    std::string NannyService;
    std::string AllocatedForBundle;
    bool Allocated;
    NBundleControllerClient::TInstanceResourcesPtr Resource;

    std::optional<TInstant> DeallocatedAt;
    std::string DeallocationStrategy;

    std::optional<std::string> Zone;
    std::optional<std::string> DataCenter;

    REGISTER_YSON_STRUCT(TBundleControllerInstanceAnnotations);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBundleControllerInstanceAnnotations)

////////////////////////////////////////////////////////////////////////////////

struct TCypressAnnotations
    : public NYTree::TYsonStruct
{
    std::optional<std::string> PodId;

    REGISTER_YSON_STRUCT(TCypressAnnotations);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCypressAnnotations)

////////////////////////////////////////////////////////////////////////////////

struct TTabletSlot
    : public NYTree::TYsonStruct
{
    std::string TabletCellBundle;
    std::string CellId;
    int PeerId;
    std::string State;

    REGISTER_YSON_STRUCT(TTabletSlot);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTabletSlot)

////////////////////////////////////////////////////////////////////////////////

struct TCmsMaintenanceRequest
    : public NYTree::TYsonStruct
{
    REGISTER_YSON_STRUCT(TCmsMaintenanceRequest);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCmsMaintenanceRequest)

////////////////////////////////////////////////////////////////////////////////

struct TMemoryCategory
    : public NYTree::TYsonStruct
{
    i64 Used;
    i64 Limit;

    REGISTER_YSON_STRUCT(TMemoryCategory);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMemoryCategory)

////////////////////////////////////////////////////////////////////////////////

struct TTabletNodeMemoryStatistics
    : public NYTree::TYsonStruct
{
    TMemoryCategoryPtr TabletDynamic;
    TMemoryCategoryPtr TabletStatic;

    REGISTER_YSON_STRUCT(TTabletNodeMemoryStatistics);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTabletNodeMemoryStatistics)

////////////////////////////////////////////////////////////////////////////////

struct TTabletNodeStatistics
    : public NYTree::TYsonStruct
{
    TTabletNodeMemoryStatisticsPtr Memory;

    REGISTER_YSON_STRUCT(TTabletNodeStatistics);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTabletNodeStatistics)

////////////////////////////////////////////////////////////////////////////////

struct TInstanceInfoBase
    : public NYTree::TYsonStruct
{
    TBundleControllerInstanceAnnotationsPtr BundleControllerAnnotations;
    TCypressAnnotationsPtr CypressAnnotations;
    THashMap<std::string, TCmsMaintenanceRequestPtr> CmsMaintenanceRequests;

    // NB: This method should be pure virtual but intermediate yson structs must be
    // self-contained.
    virtual bool IsOnline() const;

    REGISTER_YSON_STRUCT(TInstanceInfoBase);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TInstanceInfoBase)

////////////////////////////////////////////////////////////////////////////////

struct TTabletNodeInfo
    : public TInstanceInfoBase
{
    bool Banned;
    bool Decommissioned;
    bool DisableTabletCells;
    std::optional<bool> EnableBundleBalancer;
    std::string Host;
    std::string State;
    THashSet<std::string> Tags;
    THashSet<std::string> UserTags;
    std::vector<TTabletSlotPtr> TabletSlots;
    TInstant LastSeenTime;
    TTabletNodeStatisticsPtr Statistics;
    std::string Rack;

    // Not registered as YSON struct field.
    ELocalNodeState LocalState = ELocalNodeState::Unknown;

    bool IsOnline() const override;

    REGISTER_YSON_STRUCT(TTabletNodeInfo);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTabletNodeInfo)

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_STRUCT(TDataNodeInfo)

struct TDataNodeInfo
    : public NYTree::TYsonStruct
{
    std::string Host;
    std::string Switch;
    std::string State;
    TInstant LastSeenTime;

    REGISTER_YSON_STRUCT(TDataNodeInfo);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDataNodeInfo)

////////////////////////////////////////////////////////////////////////////////

struct TRpcProxyAlive
    : public NYTree::TYsonStruct
{
    REGISTER_YSON_STRUCT(TRpcProxyAlive);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TRpcProxyAlive)

////////////////////////////////////////////////////////////////////////////////

struct TRpcProxyInfo
    : public TInstanceInfoBase
{
    bool Banned;
    std::string Role;
    TInstant ModificationTime;

    TRpcProxyAlivePtr Alive;

    bool IsOnline() const override;

    REGISTER_YSON_STRUCT(TRpcProxyInfo);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TRpcProxyInfo)

////////////////////////////////////////////////////////////////////////////////

struct TMediumThroughputLimits
    : public NYTree::TYsonStruct
{
    i64 WriteByteRate;
    i64 ReadByteRate;

    REGISTER_YSON_STRUCT(TMediumThroughputLimits);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMediumThroughputLimits)

////////////////////////////////////////////////////////////////////////////////

struct TBundleDynamicConfig
    : public NYTree::TYsonStruct
{
    NBundleControllerClient::TCpuLimitsPtr CpuLimits;
    NBundleControllerClient::TMemoryLimitsPtr MemoryLimits;
    THashMap<std::string, TMediumThroughputLimitsPtr> MediumThroughputLimits;
    THashMap<std::string, double> FairSharePoolWeights;

    REGISTER_YSON_STRUCT(TBundleDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBundleDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TAccountResources
    : public NYTree::TYsonStruct
{
    i64 ChunkCount;
    THashMap<std::string, i64> DiskSpacePerMedium;
    i64 NodeCount;

    REGISTER_YSON_STRUCT(TAccountResources);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TAccountResources)

////////////////////////////////////////////////////////////////////////////////

struct TSystemAccount
    : public NYTree::TYsonStruct
{
    TAccountResourcesPtr ResourceLimits;
    TAccountResourcesPtr ResourceUsage;

    REGISTER_YSON_STRUCT(TSystemAccount);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSystemAccount)

////////////////////////////////////////////////////////////////////////////////

struct TBundleSystemOptions
    : public NYTree::TYsonStruct
{
    std::string ChangelogAccount;
    std::string ChangelogPrimaryMedium;

    std::string SnapshotAccount;
    std::string SnapshotPrimaryMedium;

    int PeerCount;

    std::optional<NObjectClient::TCellTag> ClockClusterTag;

    REGISTER_YSON_STRUCT(TBundleSystemOptions);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBundleSystemOptions)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCellBalancer
