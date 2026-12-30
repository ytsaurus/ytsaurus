#include "config.h"

#include <yt/yt/library/re2/re2.h>

namespace NYT::NHiveClient {

////////////////////////////////////////////////////////////////////////////////

void TRemoteClusterConnectionPatchRule::Register(TRegistrar registrar)
{
    registrar.Parameter("cluster_regex", &TThis::ClusterRegex);
    registrar.Parameter("patch", &TThis::Patch);

    registrar.Postprocessor([] (TThis* config) {
        if (!config->ClusterRegex) {
            THROW_ERROR_EXCEPTION(
                "Remote cluster dynamic configuration rule has no cluster regex");
        }
        if (!config->Patch) {
            THROW_ERROR_EXCEPTION(
                "Dynamic configuration rule for remote clusters matching %Qv has no patch",
                config->ClusterRegex->pattern());
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TClusterDirectorySynchronizerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("sync_period", &TThis::SyncPeriod)
        .Default(TDuration::Seconds(60));

    registrar.Parameter("expire_after_successful_update_time", &TThis::ExpireAfterSuccessfulUpdateTime)
        .Alias("success_expiration_time")
        .Default(TDuration::Seconds(15));
    registrar.Parameter("expire_after_failed_update_time", &TThis::ExpireAfterFailedUpdateTime)
        .Alias("failure_expiration_time")
        .Default(TDuration::Seconds(15));

    registrar.Parameter("tvm_id_rejection_staleness_multiplier", &TThis::TvmIdRejectionStalenessMultiplier)
        .Default(3.0)
        .GreaterThanOrEqual(1.0);
}

////////////////////////////////////////////////////////////////////////////////

void TCellDirectorySynchronizerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("sync_period", &TThis::SyncPeriod)
        .Default(TDuration::Seconds(15));
    registrar.Parameter("sync_period_splay", &TThis::SyncPeriodSplay)
        .Default(TDuration::Seconds(5));
    registrar.Parameter("sync_rpc_timeout", &TThis::SyncRpcTimeout)
        .Default(TDuration::Seconds(60));

    registrar.Parameter("sync_cells_with_secondary_masters", &TThis::SyncCellsWithSecondaryMasters)
        .Default(true);
}

////////////////////////////////////////////////////////////////////////////////

void TDownedCellTrackerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("chaos_cell_expiration_time", &TThis::ChaosCellExpirationTime)
        .Default(TDuration::Seconds(10));
    registrar.Parameter("tablet_cell_expiration_time", &TThis::TabletCellExpirationTime)
        .Default(TDuration::Minutes(10));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NHiveClient
