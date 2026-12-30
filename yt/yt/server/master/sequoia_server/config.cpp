#include "config.h"

#include "private.h"

namespace NYT::NSequoiaServer {

constinit const auto Logger = SequoiaServerLogger;

////////////////////////////////////////////////////////////////////////////////

void TDynamicTableUpdateQueueConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("flush_period", &TThis::FlushPeriod)
        .Default(TDuration::MilliSeconds(100));

    registrar.Parameter("flush_batch_size", &TThis::FlushBatchSize)
        .Default(1000);

    registrar.Parameter("pause_flush", &TThis::PauseFlush)
        .Default(false);
}

////////////////////////////////////////////////////////////////////////////////

const TDynamicTableUpdateQueueConfigPtr& TDynamicGroundUpdateQueueManagerConfig::GetQueueConfig(NSequoiaClient::EGroundUpdateQueue queue) const
{
    static const auto defaultConfig = New<TDynamicTableUpdateQueueConfig>();
    auto it = Queues.find(queue);
    return it == Queues.end() ? defaultConfig : it->second;
}

void TDynamicGroundUpdateQueueManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("queues", &TThis::Queues)
        .Default();

    registrar.Parameter("profiling_period", &TThis::ProfilingPeriod)
        .Default(DefaultProfilingPeriod);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicCypressProxyTrackerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("cypress_proxy_orchid_timeout", &TThis::CypressProxyOrchidTimeout)
        .Default(TDuration::Seconds(60));
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicSequoiaManagerTestingConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("sequoia_transaction_start_failure_probability", &TThis::SequoiaTransactionStartFailureProbability)
        .GreaterThanOrEqual(0.0)
        .LessThanOrEqual(1.0)
        .Optional();
}

////////////////////////////////////////////////////////////////////////////////

bool TDynamicSequoiaManagerConfig::ShouldUseSequoiaRevisions() const noexcept
{
    return
        EnableCypressTransactionsInSequoia &&
        WrapObjectServiceExecuteIntoSequoiaTransaction &&
        EnableSequoiaRevisions;
}

void TDynamicSequoiaManagerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(false);

    registrar.Parameter("enable_cypress_transactions_in_sequoia", &TThis::EnableCypressTransactionsInSequoia)
        .Default(false);

    registrar.Parameter("enable_ground_update_queues", &TThis::EnableGroundUpdateQueues)
        .Default(false);

    registrar.Parameter("max_snapshot_capture_pause", &TThis::MaxSnapshotCapturePause)
        .Default(TDuration::Seconds(5))
        .GreaterThan(TDuration::Zero())
        .DontSerializeDefault();

    registrar.Parameter("enable_async_sequoia_transaction_start", &TThis::EnableAsyncSequoiaTransactionStart)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("testing", &TThis::Testing)
        .DefaultNew()
        .DontSerializeDefault();

    registrar.Parameter("use_shared_write_locks_for_cypress_transactions", &TThis::UseSharedWriteLocksForCypressTransactions)
        .Default(true)
        .DontSerializeDefault();

    registrar.Parameter(
        "coordinate_cypress_transaction_replication_on_cypress_transaction_coordinator",
        &TThis::CoordinateCypressTransactionReplicationOnCypressTransactionCoordinator)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter("enable_prelock_tracker", &TThis::EnablePrelockTracker)
        .Default(false);

    registrar.Parameter(
        "wrap_object_service_execute_into_sequoia_transaction",
        &TThis::WrapObjectServiceExecuteIntoSequoiaTransaction)
        .Default(false);

    registrar.Parameter(
        "replicate_cypress_transactions_via_separate_sequoia_transaction_per_coordinator",
        &TThis::ReplicateCypressTransactionsViaSeparateSequoiaTransactionPerCoordinator)
        .Default(false)
        .DontSerializeDefault();

    registrar.Parameter(
        "enable_sequoia_revisions",
        &TThis::EnableSequoiaRevisions)
        .Default(false);

    registrar.Parameter("use_coarse_grained_ordering_tags", &TThis::UseCoarseGrainedOrderingTags)
        .Default(true)
        .DontSerializeDefault();

    registrar.Parameter("use_fine_grained_ordering_tags", &TThis::UseFineGrainedOrderingTags)
        .Default(false)
        .DontSerializeDefault();

    registrar.Postprocessor([] (TThis* config) {
        YT_TLOG_ALERT_IF(
            !config->WrapObjectServiceExecuteIntoSequoiaTransaction && config->EnableSequoiaRevisions,
            "Sequoia revisions requires wrapping every ObjectService::Execute into Sequoia transaction");

        THROW_ERROR_EXCEPTION_IF(
            !config->UseCoarseGrainedOrderingTags && !config->UseFineGrainedOrderingTags,
            "Cannot disable both coarse and fine grained strong ordering tags");
    });
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSequoiaServer
