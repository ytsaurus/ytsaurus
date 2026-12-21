#pragma once

#include "public.h"

#include <yt/yt/core/ytree/yson_struct.h>

#include <yt/yt/ytlib/distributed_throttler/config.h>

namespace NYT::NSecurityServer {

////////////////////////////////////////////////////////////////////////////////

struct TSecurityManagerConfig
    : public NYTree::TYsonStruct
{
    NDistributedThrottler::TDistributedThrottlerConfigPtr UserThrottler;

    bool EnableAccessLogInRecovery;

    // COMPAT(gritukan): Remove after RecomputeAccountRefCounters.
    bool AlertOnAccountRefCounterMismatch;

    REGISTER_YSON_STRUCT(TSecurityManagerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSecurityManagerConfig)

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EAllowAlterWithoutFullRead,
    (Allow)
    (AllowAndAlert)
    (Deny)
);

////////////////////////////////////////////////////////////////////////////////


struct TDynamicSecurityManagerConfig
    : public NYTree::TYsonStruct
{
    static constexpr auto DefaultProfilingPeriod = TDuration::MilliSeconds(1000);

    TDuration AccountStatisticsGossipPeriod;
    TDuration AccountsProfilingPeriod;
    TDuration RequestRateSmoothingPeriod;
    TDuration AccountMasterMemoryUsageUpdatePeriod;

    bool SendOnlyUpdatesInAccountGossip;
    int PrimaryCellAccountGossipBatchSize;
    int SecondaryCellAccountGossipBatchSize;
    TDuration AccountStatisticsGossipProfilingPeriod;

    // COMPAT(h0pless): This is a panic button, in case account profiling breaks.
    bool EnableAccountsProfiling;
    bool EnableDetailedMasterMemoryProfiling;
    bool EnableDelayedMembershipClosureRecomputation;
    bool EnableAccessLog;

    //! Logs nodes below the subtree root during copy and move operations.
    bool EnableRecursiveCopyAccessLog;

    TDuration MembershipClosureRecomputePeriod;
    bool EnableMasterMemoryUsageValidation;
    bool EnableMasterMemoryUsageAccountOvercommitValidation;
    // COMPAT(ifsmirnov)
    bool EnableTabletResourceValidation;

    bool EnableDistributedThrottler;

    int MaxAccountSubtreeSize;

    //! A bound for number of tags per user.
    int MaxUserTagCount;

    //! A bound for user tag size.
    int MaxUserTagSize;

    //! A bound for user tag filter size.
    int MaxSubjectTagFilterSize;

    bool ForbidIrreversibleAclChanges;

    //! Period between user statistics commits.
    TDuration UserStatisticsFlushPeriod;

    // COMPAT(coteeq)
    //! Defines what to do when a user is altering table but lacks
    //! full_read permission on that table.
    EAllowAlterWithoutFullRead AllowAlterWithoutFullRead;

    // COMPAT(danilalexeev): YT-28249.
    bool CheckAllAceColumnsFullRead;

    bool AllowChangeRequestLimitsForRoot;

    // COMPAT(kvk1920): remove after 26.2.
    bool ForwardAuthenticatedUser;

    // COMPAT(theevilbird): remove after 27.1.
    // Increase clusterwide read/write limits to default for every user.
    // Don’t turn it on unless you know what you’re doing.
    bool SyncClusterwideAndDefaultLimits;

    // COMPAT(kvk1920)
    bool FixObjectTypeInAuthorizationError;

    REGISTER_YSON_STRUCT(TDynamicSecurityManagerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicSecurityManagerConfig)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSecurityServer
