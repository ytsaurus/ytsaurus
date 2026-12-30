#include "config.h"

namespace NYT::NSecurityServer {

////////////////////////////////////////////////////////////////////////////////

void TSecurityManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("user_throttler", &TThis::UserThrottler)
        .DefaultNew();

    registrar.Parameter("enable_access_log_in_recovery", &TThis::EnableAccessLogInRecovery)
        .Default(true);

    registrar.Parameter("alert_on_ref_counter_mismatch", &TThis::AlertOnAccountRefCounterMismatch)
        .Default(true);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicSecurityManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("account_statistics_gossip_period", &TThis::AccountStatisticsGossipPeriod)
        .Default(TDuration::Seconds(1));
    registrar.Parameter("accounts_profiling_period", &TThis::AccountsProfilingPeriod)
        .Default(TDuration::Seconds(60));
    registrar.Parameter("request_rate_smoothing_period", &TThis::RequestRateSmoothingPeriod)
        .Default(TDuration::Seconds(1));
    registrar.Parameter("account_master_memory_usage_update_period", &TThis::AccountMasterMemoryUsageUpdatePeriod)
        .Default(TDuration::Seconds(60));

    registrar.Parameter("send_only_updates_in_account_gossip", &TThis::SendOnlyUpdatesInAccountGossip)
        .Default(false);
    registrar.Parameter("primary_cell_account_gossip_batch_size", &TThis::PrimaryCellAccountGossipBatchSize)
        .Default(10000)
        .GreaterThan(0);
    registrar.Parameter("secondary_cell_account_gossip_batch_size", &TThis::SecondaryCellAccountGossipBatchSize)
        .Default(10000)
        .GreaterThan(0);
    registrar.Parameter("account_statistics_gossip_profiling_period", &TThis::AccountStatisticsGossipProfilingPeriod)
        .Default(DefaultProfilingPeriod);

    registrar.Parameter("enable_accounts_profiling", &TThis::EnableAccountsProfiling)
        .Default(true);
    registrar.Parameter("enable_detailed_master_memory_profiling", &TThis::EnableDetailedMasterMemoryProfiling)
        .Default(true)
        .DontSerializeDefault();
    registrar.Parameter("enable_delayed_membership_closure_recomputation", &TThis::EnableDelayedMembershipClosureRecomputation)
        .Default(true);
    registrar.Parameter("membership_closure_recomputation_period", &TThis::MembershipClosureRecomputePeriod)
        .Default(TDuration::Seconds(3));
    registrar.Parameter("enable_access_log", &TThis::EnableAccessLog)
        .Default(true);
    registrar.Parameter("enable_recursive_copy_access_log", &TThis::EnableRecursiveCopyAccessLog)
        .Default(false);
    registrar.Parameter("enable_master_memory_usage_validation", &TThis::EnableMasterMemoryUsageValidation)
        .Default(false);
    registrar.Parameter("enable_master_memory_usage_account_overcommit_validation", &TThis::EnableMasterMemoryUsageAccountOvercommitValidation)
        .Default(false);
    registrar.Parameter("enable_tablet_resource_validation", &TThis::EnableTabletResourceValidation)
        .Default(false);

    registrar.Parameter("enable_distributed_throttler", &TThis::EnableDistributedThrottler)
        .Default(false);

    registrar.Parameter("max_account_subtree_size", &TThis::MaxAccountSubtreeSize)
        .Default(1000);

    registrar.Parameter("max_user_tag_count", &TThis::MaxUserTagCount)
        .Default(128)
        .GreaterThanOrEqual(0);
    registrar.Parameter("max_user_tag_size", &TThis::MaxUserTagSize)
        .Default(128)
        .GreaterThanOrEqual(0);
    registrar.Parameter("max_subject_tag_filter_size", &TThis::MaxSubjectTagFilterSize)
        .Default(1024)
        .GreaterThanOrEqual(0);

    registrar.Parameter("forbid_irreversible_changes", &TThis::ForbidIrreversibleAclChanges)
        .Default(false);

    registrar.Parameter("user_statistics_flush_period", &TThis::UserStatisticsFlushPeriod)
        .GreaterThan(TDuration::Zero())
        .Default(TDuration::Seconds(1));

    registrar.Parameter("allow_alter_without_full_read", &TThis::AllowAlterWithoutFullRead)
        .Default(EAllowAlterWithoutFullRead::Allow);

    registrar.Parameter("check_all_ace_columns_full_read", &TThis::CheckAllAceColumnsFullRead)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("allow_change_request_limits_for_root", &TThis::AllowChangeRequestLimitsForRoot)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("forward_authenticated_user", &TThis::ForwardAuthenticatedUser)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("sync_clusterwide_and_default_limits", &TThis::SyncClusterwideAndDefaultLimits)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("fix_object_type_in_authorization_error", &TThis::FixObjectTypeInAuthorizationError)
        .Default(false)
        .DontSerializeDefault();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSecurityServer
