#pragma once

#include "public.h"

#include <yt/yt/core/misc/arithmetic_formula.h>

#include <yt/yt/core/ytree/yson_struct.h>

namespace NYT::NTabletBalancer {

const TGroupName DefaultGroupName = "default";
const TGroupName LegacyOrdinaryGroupName = "legacy";
const TGroupName LegacyInMemoryGroupName = "legacy_in_memory";

////////////////////////////////////////////////////////////////////////////////

struct TFeatureFlagConfig
    : public virtual NYTree::TYsonStruct
{
    std::optional<bool> EnableSmoothMovement;
    std::optional<bool> EnableSmoothMovementForOrdered;
    std::optional<bool> EnableInplaceSplit;
    std::optional<bool> EnableInplaceMerge;

    REGISTER_YSON_STRUCT(TFeatureFlagConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TFeatureFlagConfig)

////////////////////////////////////////////////////////////////////////////////

struct TComponentFactorConfig
    : public NYTree::TYsonStruct
{
    std::optional<double> Cell;
    std::optional<double> Node;
    std::optional<double> TableCell;
    std::optional<double> TableNode;

    static TComponentFactorConfigPtr MakeDefaultIdentity();
    static TComponentFactorConfigPtr MakeUniformIdentity();

    TComponentFactorConfigPtr MergeWith(
        const TComponentFactorConfigPtr& otherConfig) const;

    REGISTER_YSON_STRUCT(TComponentFactorConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TComponentFactorConfig)

////////////////////////////////////////////////////////////////////////////////

struct TParameterizedBalancingConfig
    : public NYTree::TYsonStruct
{
    std::string Metric;
    std::vector<std::string> Metrics;
    std::optional<bool> EnableReshard;
    std::optional<bool> PerTableUniform;
    std::optional<int> MaxActionCount;
    std::optional<int> BoundedPriorityQueueSize;
    std::optional<double> NodeDeviationThreshold;
    std::optional<double> CellDeviationThreshold;
    std::optional<double> MinRelativeMetricImprovement;
    std::optional<int> MinTabletsPerMoveRecomputationWorker;
    std::vector<TClusterName> ReplicaClusters;
    TComponentFactorConfigPtr Factors;

    std::vector<std::string> GetMetrics() const;

    REGISTER_YSON_STRUCT(TParameterizedBalancingConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TParameterizedBalancingConfig)

////////////////////////////////////////////////////////////////////////////////

struct TTabletBalancingGroupConfig
    : public TFeatureFlagConfig
{
    bool EnableMove;
    bool EnableReshard;

    EBalancingType Type;
    TParameterizedBalancingConfigPtr Parameterized;
    TTimeFormula Schedule;

    REGISTER_YSON_STRUCT(TTabletBalancingGroupConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTabletBalancingGroupConfig)

////////////////////////////////////////////////////////////////////////////////

//! Frozen.
struct TMasterBundleTabletBalancerConfig
    : public virtual NYTree::TYsonStruct
{
    bool EnableInMemoryCellBalancer;
    bool EnableCellBalancer;
    bool EnableTabletSizeBalancer;
    bool EnableStandaloneTabletBalancer;

    bool EnableTabletCellSmoothing;

    double HardInMemoryCellBalanceThreshold;
    double SoftInMemoryCellBalanceThreshold;

    i64 MinTabletSize;
    i64 MaxTabletSize;
    i64 DesiredTabletSize;

    i64 MinInMemoryTabletSize;
    i64 MaxInMemoryTabletSize;
    i64 DesiredInMemoryTabletSize;

    double TabletToCellRatio;

    TTimeFormula TabletBalancerSchedule;

    bool EnableVerboseLogging;

    REGISTER_YSON_STRUCT(TMasterBundleTabletBalancerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMasterBundleTabletBalancerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TBundleTabletBalancerConfig
    : public TMasterBundleTabletBalancerConfig
    , public TFeatureFlagConfig
{
    bool EnableParameterizedByDefault;
    std::optional<TGroupName> DefaultInMemoryGroup;
    bool EnablePickPivotKeys;
    double SafeUsedTabletStaticRatio;

    THashMap<TGroupName, TTabletBalancingGroupConfigPtr> Groups;

    REGISTER_YSON_STRUCT(TBundleTabletBalancerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBundleTabletBalancerConfig)

////////////////////////////////////////////////////////////////////////////////

//! Frozen.
struct TMasterTableTabletBalancerConfig
    : public virtual NYTree::TYsonStruct
{
    bool EnableAutoReshard;
    bool EnableAutoTabletMove;

    std::optional<i64> MinTabletSize;
    std::optional<i64> MaxTabletSize;
    std::optional<i64> DesiredTabletSize;
    std::optional<int> DesiredTabletCount;
    std::optional<int> MinTabletCount;
    bool EnableVerboseLogging;

    REGISTER_YSON_STRUCT(TMasterTableTabletBalancerConfig);

    static void Register(TRegistrar registrar);

public:
    // COMPAT(ifsmirnov)
    void SetMinTabletSize(std::optional<i64> value);

    void SetDesiredTabletSize(std::optional<i64> value);

    void SetMaxTabletSize(std::optional<i64> value);

    void SetDesiredTabletCount(std::optional<int> value);

private:
    void CheckTabletSizeInequalities() const;
    void ValidateDesiredTabletCount(std::optional<int> value) const;

    void SetTabletSizeConstraint(std::optional<i64>* member, std::optional<i64> value);
};

DEFINE_REFCOUNTED_TYPE(TMasterTableTabletBalancerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TTableTabletBalancerConfig
    : public TMasterTableTabletBalancerConfig
    , public TFeatureFlagConfig
{
    std::optional<bool> EnableParameterized;
    std::optional<TGroupName> Group;
    std::optional<double> DesiredTabletMetric;
    THashMap<TClusterName, std::vector<NYPath::TYPath>> ReplicaPathOverrides;

    REGISTER_YSON_STRUCT(TTableTabletBalancerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTableTabletBalancerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TEffectiveTableConfig
{
    i64 MinTabletSize = 0;
    i64 MaxTabletSize = 0;
    i64 DesiredTabletSize = 0;

    TTimeFormula Schedule;

    std::optional<TGroupName> GroupName;
    TTabletBalancingGroupConfigPtr GroupConfig;
};

void Serialize(const TEffectiveTableConfig& config, NYson::IYsonConsumer* consumer);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletBalancer
