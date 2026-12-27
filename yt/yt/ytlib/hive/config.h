#pragma once

#include "public.h"

#include <yt/yt/core/rpc/config.h>

#include <yt/yt/library/re2/public.h>

namespace NYT::NHiveClient {

////////////////////////////////////////////////////////////////////////////////

struct TCellDirectoryConfig
    : public NRpc::TBalancingChannelConfigBase
{
    REGISTER_YSON_STRUCT(TCellDirectoryConfig);

    static void Register(TRegistrar)
    { }
};

DEFINE_REFCOUNTED_TYPE(TCellDirectoryConfig)

////////////////////////////////////////////////////////////////////////////////

struct TRemoteClusterConnectionPatchRule
    : public NYTree::TYsonStruct
{
    NRe2::TRe2Ptr ClusterRegex;
    NYTree::IMapNodePtr Patch;

    REGISTER_YSON_STRUCT(TRemoteClusterConnectionPatchRule);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TRemoteClusterConnectionPatchRule)

////////////////////////////////////////////////////////////////////////////////

struct TClusterDirectorySynchronizerConfig
    : public NYTree::TYsonStruct
{
    //! Interval between consequent directory updates.
    TDuration SyncPeriod;

    //! TTL for GetClusterMeta request.
    TDuration ExpireAfterSuccessfulUpdateTime;
    TDuration ExpireAfterFailedUpdateTime;

    //! If the last successful directory update is older than
    //! sync_period * tvm_id_rejection_staleness_multiplier,
    //! unknown source TVM ids are rejected with a retryable error.
    double TvmIdRejectionStalenessMultiplier;

    REGISTER_YSON_STRUCT(TClusterDirectorySynchronizerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TClusterDirectorySynchronizerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TCellDirectorySynchronizerConfig
    : public NYTree::TYsonStruct
{
    //! Interval between consequent directory updates.
    TDuration SyncPeriod;

    //! Splay for directory updates period.
    TDuration SyncPeriodSplay;

    //! Timeout for SyncCells requests.
    TDuration SyncRpcTimeout;

    //! If |true| and cluster is multicell, SyncCells request
    //! will be sent to some secondary master.
    bool SyncCellsWithSecondaryMasters;

    REGISTER_YSON_STRUCT(TCellDirectorySynchronizerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCellDirectorySynchronizerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TDownedCellTrackerConfig
    : public NYTree::TYsonStruct
{
    //! Time for cell tracker to forget downed chaos cells.
    TDuration ChaosCellExpirationTime;

    //! Time for cell tracker to forget downed cells of other types.
    TDuration TabletCellExpirationTime;

    REGISTER_YSON_STRUCT(TDownedCellTrackerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDownedCellTrackerConfig)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NHiveClient
